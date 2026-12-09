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
    using System.Collections.Generic;
    using System.Threading;
    using System.Threading.Tasks;
    using Azure;
    using Azure.Data.Tables;

    // Existence checks use the original client because our SAS cannot list tables.
    // Paging also keeps the original client to avoid migration checks while reading rows.
    // This is fine because paging does not require any write operations, which are what must be
    // strictly gated during migration by SAS access.
    sealed class MigratingTable : Table
    {
        readonly MigratingAzureStorageClient azureStorageClient;
        TableClient? cachedClient;

        protected override TableClient Client => Volatile.Read(ref this.cachedClient)
            ?? LazyInitializer.EnsureInitialized(ref this.cachedClient, () => this.azureStorageClient.GetTableClient(base.Client))!;

        public MigratingTable(
            MigratingAzureStorageClient azureStorageClient,
            TableServiceClient tableServiceClient,
            string tableName)
            : base(azureStorageClient, tableServiceClient, tableName)
        {
            this.azureStorageClient = azureStorageClient;
        }

        public async override Task<bool> CreateIfNotExistsAsync(CancellationToken cancellationToken = default)
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            return await base.CreateIfNotExistsAsync(cancellationToken).ConfigureAwait(false);
        }

        public override Task<bool> DeleteIfExistsAsync(CancellationToken cancellationToken = default)
        {
            return Task.FromException<bool>(MigratingAzureStorageClient.ResourceDeletionNotSupported());
        }

        public override Task DeleteAsync(CancellationToken cancellationToken = default)
        {
            return Task.FromException(MigratingAzureStorageClient.ResourceDeletionNotSupported());
        }

        public async override Task ReplaceEntityAsync<T>(
            T tableEntity,
            ETag ifMatch,
            CancellationToken cancellationToken = default)
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            await base.ReplaceEntityAsync<T>(tableEntity, ifMatch, cancellationToken).ConfigureAwait(false);
        }

        public async override Task DeleteEntityAsync<T>(
            T tableEntity,
            ETag ifMatch = default,
            CancellationToken cancellationToken = default)
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            await base.DeleteEntityAsync<T>(tableEntity, ifMatch, cancellationToken).ConfigureAwait(false);
        }

        public async override Task<Response> InsertEntityAsync<T>(
            T tableEntity,
            CancellationToken cancellationToken = default)
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            return await base.InsertEntityAsync<T>(tableEntity, cancellationToken).ConfigureAwait(false);
        }

        public async override Task<Response> MergeEntityAsync<T>(
            T tableEntity,
            ETag ifMatch,
            CancellationToken cancellationToken = default)
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            return await base.MergeEntityAsync<T>(tableEntity, ifMatch, cancellationToken).ConfigureAwait(false);
        }

        public async override Task InsertOrMergeEntityAsync<T>(
            T tableEntity,
            CancellationToken cancellationToken = default)
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            await base.InsertOrMergeEntityAsync<T>(tableEntity, cancellationToken).ConfigureAwait(false);
        }

        public async override Task InsertOrReplaceEntityAsync<T>(
            T tableEntity,
            CancellationToken cancellationToken = default)
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            await base.InsertOrReplaceEntityAsync<T>(tableEntity, cancellationToken).ConfigureAwait(false);
        }

        protected async override Task<TableTransactionResults> DeleteEntitiesIndividuallyAsync(
            List<TableTransactionAction> batch,
            CancellationToken cancellationToken)
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            return await base.DeleteEntitiesIndividuallyAsync(batch, cancellationToken).ConfigureAwait(false);
        }

        public async override Task<TableTransactionResults> ExecuteBatchAsync(
            IEnumerable<TableTransactionAction> batchOperation,
            CancellationToken cancellationToken = default)
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            return await base.ExecuteBatchAsync(batchOperation, cancellationToken).ConfigureAwait(false);
        }
    }
}
