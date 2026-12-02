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
    using System.Text;
    using System.Threading;
    using System.Threading.Tasks;
    using Azure.Core;
    using Azure.Data.Tables;
    using Azure.Storage.Blobs;
    using Azure.Storage.Blobs.Specialized;
    using Azure.Storage.Queues;
    using DurableTask.AzureStorage.Http;
    using DurableTask.AzureStorage.Monitoring;

    class AzureStorageClient
    {
        readonly BlobServiceClient blobClient;
        readonly QueueServiceClient queueClient;
        readonly TableServiceClient tableClient;
        readonly MigrationSasManager? migration;
        readonly bool isMigrationActive;
        readonly SemaphoreSlim? initializationLock;
        volatile bool migrationInitialized;
        readonly QueueClientOptions? sasQueueOptions;
        readonly TableClientOptions? sasTableOptions;
        readonly BlobClientOptions? sasBlobOptions;
        readonly ConcurrentDictionary<string, QueueClient>? sasQueues;
        readonly ConcurrentDictionary<string, TableClient>? sasTables;
        readonly ConcurrentDictionary<string, BlobContainerClient>? sasContainers;

        public event Action? MigrationEnding;
        public bool IsMigrationActive => this.isMigrationActive;
        public bool IsMigrationEnding => this.isMigrationActive && this.migration!.IsMigrationEnding;

        public async Task InitializeMigrationAsync(
            bool refresh = false,
            CancellationToken cancellationToken = default)
        {
            // If no migration is active, or if migration has already been initialized and no refresh is requested, return early.
            if (!this.IsMigrationActive || (!refresh && this.migrationInitialized))
            {
                return;
            }

            await this.initializationLock!.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                // Another caller may have initialized while we waited.
                if (refresh || !this.migrationInitialized)
                {
                    this.migrationInitialized = false;
                    await this.migration!.RefreshAsync(cancellationToken).ConfigureAwait(false);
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
            if (!this.IsMigrationActive)
            {
                return;
            }

            // Finish initialization before stopping the loop it starts.
            await this.initializationLock!.WaitAsync().ConfigureAwait(false);
            try
            {
                await this.migration!.StopRefreshing().ConfigureAwait(false);
            }
            finally
            {
                this.initializationLock.Release();
            }
        }

        public async Task EnsureAccessAsync(CancellationToken cancellationToken)
        {
            if (this.isMigrationActive)
            {
                await this.InitializeMigrationAsync(cancellationToken: cancellationToken).ConfigureAwait(false);
                this.migration!.EnsureAccess();
            }
        }

        public void ThrowIfMigrationResourceDeletion()
        {
            if (this.isMigrationActive)
            {
                throw new OrchestrationServiceUnavailableException("Task hub resource deletion is not supported during migration.");
            }
        }

        public QueueClient GetQueueClient(QueueClient original)
        {
            return !this.isMigrationActive ? original : this.sasQueues!.GetOrAdd(
                original.Name,
                name => new QueueClient(original.Uri, this.migration!.GetCredential('q', name), this.sasQueueOptions));
        }

        public TableClient GetTableClient(TableClient original)
        {
            return !this.isMigrationActive ? original : this.sasTables!.GetOrAdd(
                original.Name,
                name => new TableClient(original.Uri, this.migration!.GetCredential('t', name), this.sasTableOptions));
        }

        public BlobContainerClient GetBlobContainerClient(BlobContainerClient original)
        {
            return !this.isMigrationActive ? original : this.sasContainers!.GetOrAdd(
                original.Name,
                name => new BlobContainerClient(original.Uri, this.migration!.GetCredential('b', name), this.sasBlobOptions));
        }

        public BlockBlobClient GetBlockBlobClient(BlockBlobClient original)
        {
            return !this.isMigrationActive ? original : this.GetBlobContainerClient(
                this.blobClient.GetBlobContainerClient(original.BlobContainerName)).GetBlockBlobClient(original.Name);
        }

        public AzureStorageClient(AzureStorageOrchestrationServiceSettings settings, Guid? migrationId = null)
        {
            if (settings == null)
            {
                throw new ArgumentNullException(nameof(settings));
            }

            if (settings.StorageAccountClientProvider == null)
            {
                throw new ArgumentException("Storage account client provider is not specified.", nameof(settings));
            }

            this.isMigrationActive = migrationId.HasValue;
            this.Settings = settings;
            this.Stats = new AzureStorageOrchestrationServiceStats();

            var throttlingPolicy = new ThrottlingHttpPipelinePolicy(this.Settings.MaxStorageOperationConcurrency);
            var timeoutPolicy = new LeaseTimeoutHttpPipelinePolicy(this.Settings.LeaseRenewInterval);
            var monitoringPolicy = new MonitoringHttpPipelinePolicy(this.Stats);

            QueueClientOptions? queueManagementOptions = null;
            BlobClientOptions? blobManagementOptions = null;
            TableClientOptions? tableManagementOptions = null;
            this.queueClient = CreateClient(
                settings.StorageAccountClientProvider.Queue,
                options =>
                {
                    queueManagementOptions = options;
                    ConfigureQueueClientPolicies(options);
                });
            if (settings.HasTrackingStoreStorageAccount)
            {
                this.blobClient = CreateClient(
                    settings.TrackingServiceClientProvider!.Blob,
                    options =>
                    {
                        blobManagementOptions = options;
                        ConfigureClientPolicies(options);
                    });
                this.tableClient = CreateClient(
                    settings.TrackingServiceClientProvider!.Table,
                    options =>
                    {
                        tableManagementOptions = options;
                        ConfigureClientPolicies(options);
                    });
            }
            else
            {
                this.blobClient = CreateClient(
                    settings.StorageAccountClientProvider.Blob,
                    options =>
                    {
                        blobManagementOptions = options;
                        ConfigureClientPolicies(options);
                    });
                this.tableClient = CreateClient(
                    settings.StorageAccountClientProvider.Table,
                    options =>
                    {
                        tableManagementOptions = options;
                        ConfigureClientPolicies(options);
                    });
            }

            if (migrationId.HasValue)
            {
                this.initializationLock = new SemaphoreSlim(1, 1);
                this.sasQueues = new ConcurrentDictionary<string, QueueClient>();
                this.sasTables = new ConcurrentDictionary<string, TableClient>();
                this.sasContainers = new ConcurrentDictionary<string, BlobContainerClient>();

                this.migration = new MigrationSasManager(
                    settings,
                    migrationId.Value,
                    this.blobClient,
                    this.queueClient,
                    this.tableClient,
                    (settings.TrackingServiceClientProvider ?? settings.StorageAccountClientProvider).Table,
                    () => this.MigrationEnding?.Invoke());

                // Retry authentication failures once with a refreshed SAS.
                MigrationSasRetryPolicy sasRetry = new(this.migration);

                // Get fresh provider options before adding migration policies.
                this.sasQueueOptions = CreateMigrationOptions(settings.StorageAccountClientProvider.Queue, queueManagementOptions!);
                this.sasQueueOptions.AddPolicy(sasRetry, HttpPipelinePosition.PerCall);
                ConfigureQueueClientPolicies(this.sasQueueOptions);
                this.sasQueueOptions.AddPolicy(new MigrationRequestPolicy(this.migration, useDelegationVersion: true), HttpPipelinePosition.PerRetry);
                TrackingServiceClientProvider trackingProvider = settings.TrackingServiceClientProvider ?? settings.StorageAccountClientProvider;
                this.sasTableOptions = CreateMigrationOptions(trackingProvider.Table, tableManagementOptions!);
                this.sasTableOptions.AddPolicy(sasRetry, HttpPipelinePosition.PerCall);
                ConfigureClientPolicies(this.sasTableOptions);
                this.sasTableOptions.AddPolicy(new MigrationRequestPolicy(this.migration, useDelegationVersion: true), HttpPipelinePosition.PerRetry);
                this.sasBlobOptions = CreateMigrationOptions(trackingProvider.Blob, blobManagementOptions!);
                this.sasBlobOptions.AddPolicy(sasRetry, HttpPipelinePosition.PerCall);
                ConfigureClientPolicies(this.sasBlobOptions);
                this.sasBlobOptions.AddPolicy(new MigrationRequestPolicy(this.migration), HttpPipelinePosition.PerRetry);
            }

            void ConfigureClientPolicies<TClientOptions>(TClientOptions options) where TClientOptions : ClientOptions
            {
                options.AddPolicy(throttlingPolicy!, HttpPipelinePosition.PerCall);
                options.AddPolicy(timeoutPolicy!, HttpPipelinePosition.PerCall);
                options.AddPolicy(monitoringPolicy!, HttpPipelinePosition.PerRetry);
            }

            void ConfigureQueueClientPolicies(QueueClientOptions options)
            {
                // Configure message encoding based on settings
                options.MessageEncoding = this.Settings.QueueClientMessageEncoding switch
                {
                    QueueClientMessageEncoding.UTF8 => QueueMessageEncoding.None,
                    QueueClientMessageEncoding.Base64 => QueueMessageEncoding.Base64,
                    _ => throw new ArgumentException($"Unsupported encoding strategy: {this.Settings.QueueClientMessageEncoding}")
                };

                // Base64-encoded clients will fail to decode messages sent in UTF-8 format.
                // This handler catches decoding failures and update the message with its the original content,
                // so that the client can successfully process it on the next attempt.
                if (this.Settings.QueueClientMessageEncoding == QueueClientMessageEncoding.Base64)
                {
                    options.MessageDecodingFailed += async (QueueMessageDecodingFailedEventArgs args) =>
                    {
                        this.Settings.Logger.GeneralWarning(
                            this.QueueAccountName,
                            this.Settings.TaskHubName,
                            $"Base64-encoded queue client failed to decode message with ID: {args.ReceivedMessage.MessageId}. " +
                            "The message appears to have been originally sent using UTF-8 encoding. " +
                            "Will attempt to re-encode the message content as Base64 and update the queue message in-place " +
                            "so it can be successfully processed on the next attempt."
                        );
                        
                        if (args.ReceivedMessage != null)
                        {
                            var queueMessage = args.ReceivedMessage;

                            try
                            {
                                // Get the raw message content and update the message.
                                string originalJson = Encoding.UTF8.GetString(queueMessage.Body.ToArray());

                                // Update the message in the queue with the Base64-encoded body
                                if (args.IsRunningSynchronously)
                                {
                                    args.Queue.UpdateMessage(
                                        queueMessage.MessageId,
                                        queueMessage.PopReceipt,
                                        originalJson,
                                        TimeSpan.FromSeconds(0));
                                }
                                else
                                {
                                    await args.Queue.UpdateMessageAsync(
                                        queueMessage.MessageId,
                                        queueMessage.PopReceipt,
                                        originalJson,
                                        TimeSpan.FromSeconds(0));
                                }
                            }
                            catch (Exception ex)
                            {
                                // If re-encoding or update fails, rethrow the error to be handled upstream
                                throw new InvalidOperationException(
                                    $"Failed to re-encode and update UTF-8 message as Base64. MessageId: {queueMessage.MessageId}", ex);
                            }
                        }
                    };
                }

                ConfigureClientPolicies(options);
            }
        }

        public AzureStorageOrchestrationServiceSettings Settings { get; }

        public AzureStorageOrchestrationServiceStats Stats { get; }

        public string BlobAccountName => this.blobClient.AccountName;

        public string QueueAccountName => this.queueClient.AccountName;

        public string TableAccountName => this.tableClient.AccountName;

        public Blob GetBlobReference(string container, string blobName)
        {
            return new Blob(this, this.blobClient, container, blobName);
        }

        internal Blob GetBlobReference(Uri blobUri)
        {
            return new Blob(this, this.blobClient, blobUri);
        }

        public BlobContainer GetBlobContainerReference(string container)
        {
            return new BlobContainer(this, this.blobClient, container);
        }

        public Queue GetQueueReference(string queueName)
        {
            return new Queue(this, this.queueClient, queueName);
        }

        public Table GetTableReference(string tableName)
        {
            return new Table(this, this.tableClient, tableName);
        }

        static TClient CreateClient<TClient, TClientOptions>(
            IStorageServiceClientProvider<TClient, TClientOptions> storageProvider,
            Action<TClientOptions> configurePolicies)
            where TClientOptions : ClientOptions
        {
            TClientOptions options = storageProvider.CreateOptions();

            // Disable distributed tracing by default to reduce the noise in the traces.
            options.Diagnostics.IsDistributedTracingEnabled = false;

            configurePolicies?.Invoke(options);

            return storageProvider.CreateClient(options);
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
