//  ----------------------------------------------------------------------------------
//  Copyright Microsoft Corporation
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//  http://www.apache.org/licenses/LICENSE-2.0
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
//  ----------------------------------------------------------------------------------
#nullable enable
namespace DurableTask.AzureStorage.Storage
{
    using System;
    using System.Collections.Concurrent;
    using System.Threading;
    using System.Threading.Tasks;
    using Azure.Core;
    using Azure.Data.Tables;
    using Azure.Storage.Blobs;
    using Azure.Storage.Blobs.Specialized;
    using Azure.Storage.Queues;
    using DurableTask.AzureStorage.Http;

    sealed class MigratingAzureStorageClient : AzureStorageClient
    {
        readonly MigrationSasManager migration;
        readonly SemaphoreSlim initializationLock = new(1, 1);
        readonly QueueClientOptions sasQueueOptions;
        readonly TableClientOptions sasTableOptions;
        readonly BlobClientOptions sasBlobOptions;
        readonly ConcurrentDictionary<string, QueueClient> sasQueues = new();
        readonly ConcurrentDictionary<string, TableClient> sasTables = new();
        readonly ConcurrentDictionary<string, BlobContainerClient> sasContainers = new();
        volatile bool migrationInitialized;

        public MigratingAzureStorageClient(
            AzureStorageOrchestrationServiceSettings settings,
            Guid migrationId)
            : base(settings)
        {
            StorageAccountClientProvider provider = settings.StorageAccountClientProvider!;
            TrackingServiceClientProvider trackingProvider = settings.TrackingServiceClientProvider ?? provider;
            this.migration = new MigrationSasManager(
                settings,
                migrationId,
                this.blobClient,
                this.queueClient,
                this.tableClient,
                trackingProvider.Table,
                () => this.MigrationEnding?.Invoke());

            // Retry authentication failures once with a refreshed SAS.
            MigrationSasRetryPolicy sasRetry = new(this.migration);

            // Get fresh provider options before adding migration policies.
            this.sasQueueOptions = CreateMigrationOptions(provider.Queue, this.queueOptions);
            this.sasQueueOptions.AddPolicy(sasRetry, HttpPipelinePosition.PerCall);
            this.ConfigureQueueClientPolicies(this.sasQueueOptions);
            this.sasQueueOptions.AddPolicy(new MigrationRequestPolicy(this.migration, useDelegationVersion: true), HttpPipelinePosition.PerRetry);
            this.sasTableOptions = CreateMigrationOptions(trackingProvider.Table, this.tableOptions);
            this.sasTableOptions.AddPolicy(sasRetry, HttpPipelinePosition.PerCall);
            this.ConfigureClientPolicies(this.sasTableOptions);
            this.sasTableOptions.AddPolicy(new MigrationRequestPolicy(this.migration, useDelegationVersion: true), HttpPipelinePosition.PerRetry);
            this.sasBlobOptions = CreateMigrationOptions(trackingProvider.Blob, this.blobOptions);
            this.sasBlobOptions.AddPolicy(sasRetry, HttpPipelinePosition.PerCall);
            this.ConfigureClientPolicies(this.sasBlobOptions);
            this.sasBlobOptions.AddPolicy(new MigrationRequestPolicy(this.migration), HttpPipelinePosition.PerRetry);
        }

        public event Action? MigrationEnding;

        public bool IsMigrationEnding => this.migration.IsMigrationEnding;

        public async Task InitializeMigrationAsync(
            bool refresh = false,
            CancellationToken cancellationToken = default)
        {
            if (!refresh && this.migrationInitialized)
            {
                return;
            }

            await this.initializationLock.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                // Another caller may have initialized while we waited.
                if (refresh || !this.migrationInitialized)
                {
                    this.migrationInitialized = false;
                    await this.migration.RefreshAsync(cancellationToken).ConfigureAwait(false);
                    _ = this.migration.StartRefreshLoop();
                    this.migrationInitialized = true;
                }
            }
            finally
            {
                this.initializationLock.Release();
            }
        }

        public async Task StopMigrationTokenRefreshAsync()
        {
            // Finish initialization before stopping the loop it starts.
            await this.initializationLock.WaitAsync().ConfigureAwait(false);
            try
            {
                await this.migration.StopRefreshing().ConfigureAwait(false);
            }
            finally
            {
                this.initializationLock.Release();
            }
        }

        internal async Task EnsureAccessAsync(CancellationToken cancellationToken)
        {
            await this.InitializeMigrationAsync(cancellationToken: cancellationToken).ConfigureAwait(false);
            this.migration.EnsureAccess();
        }

        internal static OrchestrationServiceUnavailableException ResourceDeletionNotSupported()
        {
            return new("Task hub resource deletion is not supported during migration.");
        }

        public QueueClient GetQueueClient(QueueClient original)
        {
            return this.sasQueues.GetOrAdd(
                original.Name,
                name => new QueueClient(original.Uri, this.migration.GetCredential('q', name), this.sasQueueOptions));
        }

        public TableClient GetTableClient(TableClient original)
        {
            return this.sasTables.GetOrAdd(
                original.Name,
                name => new TableClient(original.Uri, this.migration.GetCredential('t', name), this.sasTableOptions));
        }

        public BlobContainerClient GetBlobContainerClient(BlobContainerClient original)
        {
            if (original == null)
            {
                throw new ArgumentNullException(nameof(original));
            }

            Blob.ValidateContainerName(original.Name, nameof(original));
            return this.sasContainers.GetOrAdd(
                original.Name,
                name => new BlobContainerClient(original.Uri, this.migration.GetCredential('b', name), this.sasBlobOptions));
        }

        internal bool HasCachedBlobContainerSas(string containerName)
        {
            return this.sasContainers.ContainsKey(containerName);
        }

        public BlockBlobClient GetBlockBlobClient(BlockBlobClient original)
        {
            if (original == null)
            {
                throw new ArgumentNullException(nameof(original));
            }

            return this.GetBlockBlobClient(original, original.BlobContainerName);
        }

        internal BlockBlobClient GetBlockBlobClient(BlockBlobClient original, string expectedContainerName)
        {
            if (original == null)
            {
                throw new ArgumentNullException(nameof(original));
            }

            Blob.ValidateContainerName(expectedContainerName, nameof(expectedContainerName));
            Blob.ValidateBlobName(original.Name, nameof(original));

            BlobContainerClient expectedContainerClient = this.blobClient.GetBlobContainerClient(expectedContainerName);
            if (!Blob.IsSdkClientInContainer(original.Uri, expectedContainerClient.Uri))
            {
                throw new ArgumentException(
                    $"Blob URI must belong to container '{expectedContainerName}'.",
                    nameof(original));
            }

            BlobContainerClient sasContainerClient = this.GetBlobContainerClient(expectedContainerClient);
            BlockBlobClient sasBlobClient = sasContainerClient.GetBlockBlobClient(original.Name);
            if (!Blob.IsSdkClientInContainer(sasBlobClient.Uri, sasContainerClient.Uri))
            {
                throw new ArgumentException(
                    $"Blob '{original.Name}' must resolve within container '{expectedContainerName}'.",
                    nameof(original));
            }

            return sasBlobClient;
        }

        public override Blob GetBlobReference(string container, string blobName)
        {
            return new MigratingBlob(this, this.blobClient, container, blobName);
        }

        internal override Blob GetBlobReference(Uri blobUri)
        {
            return new MigratingBlob(this, this.blobClient, blobUri);
        }

        public override BlobContainer GetBlobContainerReference(string container)
        {
            return new MigratingBlobContainer(this, this.blobClient, container);
        }

        public override Queue GetQueueReference(string queueName)
        {
            return new MigratingQueue(this, this.queueClient, queueName);
        }

        public override Table GetTableReference(string tableName)
        {
            return new MigratingTable(this, this.tableClient, tableName);
        }

        static TOptions CreateMigrationOptions<TClient, TOptions>(
            IStorageServiceClientProvider<TClient, TOptions> provider,
            TOptions managementOptions)
            where TOptions : ClientOptions
        {
            TOptions options = provider.CreateFreshOptions();
            if (ReferenceEquals(options, managementOptions))
            {
                throw new InvalidOperationException("Migration requires fresh client options. Use an options factory that returns a new options object on every call.");
            }

            // Disable distributed tracing by default to reduce the noise in the traces.
            options.Diagnostics.IsDistributedTracingEnabled = false;

            // Disable SDK retries so that migration can rely on a strict deadline per request.
            // Authentication failures still get one refresh and retry.
            options.RetryPolicy = null;
            options.Retry.MaxRetries = 0;
            return options;
        }
    }
}
