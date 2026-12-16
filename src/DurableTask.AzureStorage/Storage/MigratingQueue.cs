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
    using System.Collections.Generic;
    using System.Threading;
    using System.Threading.Tasks;
    using Azure.Storage.Queues;
    using Azure.Storage.Queues.Models;

    sealed class MigratingQueue : Queue
    {
        readonly MigratingAzureStorageClient azureStorageClient;
        QueueClient? cachedClient;

        protected override QueueClient Client => Volatile.Read(ref this.cachedClient)
            ?? LazyInitializer.EnsureInitialized(ref this.cachedClient, () => this.azureStorageClient.GetQueueClient(base.Client))!;

        public MigratingQueue(
            MigratingAzureStorageClient azureStorageClient,
            QueueServiceClient queueServiceClient,
            string queueName)
            : base(azureStorageClient, queueServiceClient, queueName)
        {
            this.azureStorageClient = azureStorageClient;
        }

        public async override Task<bool> ExistsAsync(CancellationToken cancellationToken = default)
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            return await base.ExistsAsync(cancellationToken).ConfigureAwait(false);
        }

        public async override Task<int> GetApproximateMessagesCountAsync(CancellationToken cancellationToken = default)
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            return await base.GetApproximateMessagesCountAsync(cancellationToken).ConfigureAwait(false);
        }

        public async override Task AddMessageAsync(
            string message,
            TimeSpan? visibilityDelay,
            Guid? clientRequestId = null,
            CancellationToken cancellationToken = default)
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            await base.AddMessageAsync(message, visibilityDelay, clientRequestId, cancellationToken).ConfigureAwait(false);
        }

        public async override Task<UpdateReceipt> UpdateMessageAsync(
            QueueMessage queueMessage,
            TimeSpan visibilityTimeout,
            Guid? clientRequestId = null,
            CancellationToken cancellationToken = default)
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            return await base.UpdateMessageAsync(queueMessage, visibilityTimeout, clientRequestId, cancellationToken).ConfigureAwait(false);
        }

        public async override Task DeleteMessageAsync(
            QueueMessage queueMessage,
            Guid? clientRequestId = null,
            CancellationToken cancellationToken = default)
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            await base.DeleteMessageAsync(queueMessage, clientRequestId, cancellationToken).ConfigureAwait(false);
        }

        public async override Task<QueueMessage?> GetMessageAsync(
            TimeSpan visibilityTimeout,
            CancellationToken cancellationToken = default)
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            return await base.GetMessageAsync(visibilityTimeout, cancellationToken).ConfigureAwait(false);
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

        public async override Task<IReadOnlyCollection<QueueMessage>> GetMessagesAsync(
            int batchSize,
            TimeSpan visibilityTimeout,
            CancellationToken cancellationToken = default)
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            return await base.GetMessagesAsync(batchSize, visibilityTimeout, cancellationToken).ConfigureAwait(false);
        }

        public async override Task<IReadOnlyCollection<PeekedMessage>> PeekMessagesAsync(
            int batchSize,
            CancellationToken cancellationToken = default)
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            return await base.PeekMessagesAsync(batchSize, cancellationToken).ConfigureAwait(false);
        }

        public async override Task<PeekedMessage?> PeekMessageAsync(CancellationToken cancellationToken = default)
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            return await base.PeekMessageAsync(cancellationToken).ConfigureAwait(false);
        }
    }
}
