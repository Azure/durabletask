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
    using System.IO;
    using System.Threading;
    using System.Threading.Tasks;
    using Azure.Storage.Blobs;
    using Azure.Storage.Blobs.Models;
    using Azure.Storage.Blobs.Specialized;

    sealed class MigratingBlob : Blob
    {
        readonly MigratingAzureStorageClient azureStorageClient;
        BlockBlobClient? cachedClient;

        protected override BlockBlobClient Client => Volatile.Read(ref this.cachedClient)
            ?? LazyInitializer.EnsureInitialized(ref this.cachedClient, () => this.azureStorageClient.GetBlockBlobClient(base.Client, this.ContainerName))!;

        public MigratingBlob(
            MigratingAzureStorageClient azureStorageClient,
            BlobServiceClient blobServiceClient,
            string containerName,
            string blobName)
            : base(blobServiceClient, containerName, blobName)
        {
            this.azureStorageClient = azureStorageClient;
        }

        public MigratingBlob(
            MigratingAzureStorageClient azureStorageClient,
            BlobServiceClient blobServiceClient,
            Uri blobUri)
            : base(blobServiceClient, blobUri)
        {
            this.azureStorageClient = azureStorageClient;
        }

        public async override Task<bool> ExistsAsync(CancellationToken cancellationToken = default)
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            return await base.ExistsAsync(cancellationToken).ConfigureAwait(false);
        }

        public async override Task<bool> DeleteIfExistsAsync(CancellationToken cancellationToken = default)
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            return await base.DeleteIfExistsAsync(cancellationToken).ConfigureAwait(false);
        }

        public async override Task<bool> IsLeasedAsync(CancellationToken cancellationToken = default)
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            return await base.IsLeasedAsync(cancellationToken).ConfigureAwait(false);
        }

        public async override Task UploadTextAsync(
            string content,
            string? leaseId = null,
            bool ifDoesntExist = false,
            CancellationToken cancellationToken = default)
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            await base.UploadTextAsync(content, leaseId, ifDoesntExist, cancellationToken).ConfigureAwait(false);
        }

        public async override Task UploadFromByteArrayAsync(
            byte[] buffer,
            int index,
            int byteCount,
            CancellationToken cancellationToken = default)
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            await base.UploadFromByteArrayAsync(buffer, index, byteCount, cancellationToken).ConfigureAwait(false);
        }

        public async override Task<Stream> OpenWriteAsync(CancellationToken cancellationToken = default)
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            return await base.OpenWriteAsync(cancellationToken).ConfigureAwait(false);
        }

        public async override Task<string> DownloadTextAsync(CancellationToken cancellationToken = default)
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            return await base.DownloadTextAsync(cancellationToken).ConfigureAwait(false);
        }

        public async override Task DownloadToStreamAsync(
            MemoryStream target,
            CancellationToken cancellationToken = default)
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            await base.DownloadToStreamAsync(target, cancellationToken).ConfigureAwait(false);
        }

        public async override Task<BlobDownloadStreamingResult> DownloadStreamingAsync(CancellationToken cancellationToken = default)
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            return await base.DownloadStreamingAsync(cancellationToken).ConfigureAwait(false);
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

        public async override Task ReleaseLeaseAsync(
            string leaseId,
            CancellationToken cancellationToken = default)
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            await base.ReleaseLeaseAsync(leaseId, cancellationToken).ConfigureAwait(false);
        }
    }
}
