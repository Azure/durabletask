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
    using System.Threading;
    using System.Threading.Tasks;
    using Azure.Storage.Blobs;

    // Existence checks use the original client because our SAS cannot read container properties.
    // Paging also keeps the original client to avoid migration checks while listing blobs.
    // This is fine because paging does not require any write operations, which are what must be
    // strictly gated during migration by SAS access.
    sealed class MigratingBlobContainer : BlobContainer
    {
        readonly MigratingAzureStorageClient azureStorageClient;

        public MigratingBlobContainer(
            MigratingAzureStorageClient azureStorageClient,
            BlobServiceClient blobServiceClient,
            string name)
            : base(azureStorageClient, blobServiceClient, name)
        {
            this.azureStorageClient = azureStorageClient;
        }

        public async override Task<bool> CreateIfNotExistsAsync(CancellationToken cancellationToken = default)
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            return await base.CreateIfNotExistsAsync(cancellationToken).ConfigureAwait(false);
        }

        public override Task<bool> DeleteIfExistsAsync(
            string? appLeaseId = null,
            CancellationToken cancellationToken = default)
        {
            return Task.FromException<bool>(MigratingAzureStorageClient.ResourceDeletionNotSupported());
        }

        public async override Task<string> AcquireLeaseAsync(
            TimeSpan leaseInterval,
            string leaseId,
            CancellationToken cancellationToken = default)
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            return await base.AcquireLeaseAsync(leaseInterval, leaseId, cancellationToken).ConfigureAwait(false);
        }

        public async override Task<string> ChangeLeaseAsync(
            string proposedLeaseId,
            string currentLeaseId,
            CancellationToken cancellationToken = default)
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            return await base.ChangeLeaseAsync(proposedLeaseId, currentLeaseId, cancellationToken).ConfigureAwait(false);
        }

        public async override Task RenewLeaseAsync(
            string leaseId,
            CancellationToken cancellationToken = default)
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            await base.RenewLeaseAsync(leaseId, cancellationToken).ConfigureAwait(false);
        }
    }
}
