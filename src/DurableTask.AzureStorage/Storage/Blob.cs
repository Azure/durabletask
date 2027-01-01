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
    using System.IO;
    using System.Text;
    using System.Threading;
    using System.Threading.Tasks;
    using Azure;
    using Azure.Storage.Blobs;
    using Azure.Storage.Blobs.Models;
    using Azure.Storage.Blobs.Specialized;

    class Blob
    {
        internal static readonly char[] PathSeparators = { '/', '\\' };
        static readonly char[] QueryOrFragmentDelimiters = { '?', '#' };

        readonly string containerName;
        readonly BlockBlobClient blockBlobClient;
        protected virtual BlockBlobClient Client => this.blockBlobClient;
        protected string ContainerName => this.containerName;

        public Blob(BlobServiceClient blobServiceClient, string containerName, string blobName)
        {
            this.containerName = containerName;
            this.blockBlobClient = CreateConfinedBlockBlobClient(blobServiceClient, containerName, blobName);
        }

        public Blob(BlobServiceClient blobServiceClient, Uri blobUri)
        {
            if (blobServiceClient == null)
            {
                throw new ArgumentNullException(nameof(blobServiceClient));
            }

            if (blobUri == null || !blobUri.IsAbsoluteUri)
            {
                throw new ArgumentException("Blob URI must be an absolute URI.", nameof(blobUri));
            }

            if (!IsInStorageAccount(blobUri, blobServiceClient.Uri))
            {
                throw new ArgumentException("Blob is not present in the storage account", nameof(blobUri));
            }

            if (HasTraversalSegmentInOriginalUri(blobUri))
            {
                throw new ArgumentException("Blob URI must not contain path traversal segments.", nameof(blobUri));
            }

            var builder = new BlobUriBuilder(blobUri);
            if (string.IsNullOrEmpty(builder.BlobContainerName) || string.IsNullOrEmpty(builder.BlobName))
            {
                throw new ArgumentException("Blob URI must specify both container and blob names.", nameof(blobUri));
            }

            this.containerName = builder.BlobContainerName;
            this.blockBlobClient = CreateConfinedBlockBlobClient(
                blobServiceClient,
                builder.BlobContainerName,
                builder.BlobName,
                nameof(blobUri));
        }

        internal static bool HasTraversalSegment(string? path)
        {
            if (string.IsNullOrEmpty(path))
            {
                return false;
            }

            int start = 0;
            while (start <= path!.Length)
            {
                int slash = path.IndexOfAny(PathSeparators, start);
                int end = slash >= 0 ? slash : path.Length;
                int length = end - start;
                if ((length == 1 && path[start] == '.') ||
                    (length == 2 && path[start] == '.' && path[start + 1] == '.'))
                {
                    return true;
                }

                if (slash < 0)
                {
                    break;
                }

                start = slash + 1;
            }

            return false;
        }

        internal static bool HasTraversalSegmentInOriginalUri(Uri? uri)
        {
            if (uri == null)
            {
                return false;
            }

            string raw = uri.OriginalString;
            int pathStart = 0;
            int schemeSeparator = raw.IndexOf("://", StringComparison.Ordinal);
            if (schemeSeparator >= 0)
            {
                pathStart = raw.IndexOfAny(PathSeparators, schemeSeparator + 3);
                if (pathStart < 0)
                {
                    return false;
                }
            }

            int pathEnd = raw.IndexOfAny(QueryOrFragmentDelimiters, pathStart);
            string rawPath = pathEnd >= 0 ? raw.Substring(pathStart, pathEnd - pathStart) : raw.Substring(pathStart);

            if (HasTraversalSegment(rawPath))
            {
                return true;
            }

            foreach (string segment in rawPath.Split(PathSeparators))
            {
                if (segment.IndexOf('%') >= 0 && HasTraversalSegment(Uri.UnescapeDataString(segment)))
                {
                    return true;
                }
            }

            return false;
        }

        internal static void ValidateContainerName(string containerName, string paramName = "containerName")
        {
            if (string.IsNullOrEmpty(containerName) ||
                containerName.IndexOfAny(PathSeparators) >= 0 ||
                HasTraversalSegment(containerName))
            {
                throw new ArgumentException("Container name must not be empty or contain path traversal segments.", paramName);
            }
        }

        internal static void ValidateBlobName(string blobName, string paramName = "blobName")
        {
            if (string.IsNullOrEmpty(blobName))
            {
                throw new ArgumentException("Blob name cannot be null or empty.", paramName);
            }

            if (HasTraversalSegment(blobName))
            {
                throw new ArgumentException("Blob name must not contain path traversal segments.", paramName);
            }
        }

        internal static bool IsInContainer(Uri? candidate, Uri? containerUri)
        {
            return IsInContainerCore(candidate, containerUri, allowConfiguredQuery: false);
        }

        internal static bool IsSdkClientInContainer(Uri? candidate, Uri? containerUri)
        {
            return IsInContainerCore(candidate, containerUri, allowConfiguredQuery: true);
        }

        static bool IsInContainerCore(Uri? candidate, Uri? containerUri, bool allowConfiguredQuery)
        {
            if (candidate == null || containerUri == null || !candidate.IsAbsoluteUri || !containerUri.IsAbsoluteUri)
            {
                return false;
            }

            if (HasTraversalSegmentInOriginalUri(candidate))
            {
                return false;
            }

            bool queryAllowed = allowConfiguredQuery
                ? AreQueriesEquivalent(candidate.Query, containerUri.Query)
                : candidate.Query.Length == 0;

            string containerPath = containerUri.AbsolutePath.TrimEnd('/') + "/";
            if (candidate.Scheme == containerUri.Scheme &&
                string.Equals(candidate.Host, containerUri.Host, StringComparison.OrdinalIgnoreCase) &&
                candidate.Port == containerUri.Port &&
                candidate.UserInfo.Length == 0 &&
                queryAllowed &&
                candidate.Fragment.Length == 0 &&
                candidate.AbsolutePath.StartsWith(containerPath, StringComparison.Ordinal) &&
                candidate.AbsolutePath.Length > containerPath.Length)
            {
                var blobUri = new BlobUriBuilder(candidate);
                var container = new BlobUriBuilder(containerUri);
                return string.Equals(blobUri.BlobContainerName, container.BlobContainerName, StringComparison.Ordinal) &&
                    !string.IsNullOrEmpty(blobUri.BlobName) &&
                    !HasTraversalSegment(blobUri.BlobName);
            }

            return false;
        }

        internal static BlockBlobClient CreateConfinedBlockBlobClient(
            BlobServiceClient blobServiceClient,
            string containerName,
            string blobName,
            string paramName = "blobName")
        {
            if (blobServiceClient == null)
            {
                throw new ArgumentNullException(nameof(blobServiceClient));
            }

            ValidateContainerName(containerName, nameof(containerName));
            ValidateBlobName(blobName, paramName);

            BlobContainerClient containerClient = blobServiceClient.GetBlobContainerClient(containerName);
            BlockBlobClient client = containerClient.GetBlockBlobClient(blobName);
            if (!IsSdkClientInContainer(client.Uri, containerClient.Uri))
            {
                throw new ArgumentException(
                    $"Blob '{blobName}' must resolve within container '{containerName}'.",
                    paramName);
            }

            return client;
        }

        static bool IsInStorageAccount(Uri candidate, Uri accountUri)
        {
            if (!accountUri.IsAbsoluteUri)
            {
                return false;
            }

            bool queryAllowed = candidate.Query.Length == 0 ||
                (accountUri.Query.Length > 0 && AreQueriesEquivalent(candidate.Query, accountUri.Query));

            string accountPath = accountUri.AbsolutePath.TrimEnd('/') + "/";
            return candidate.Scheme == accountUri.Scheme &&
                string.Equals(candidate.Host, accountUri.Host, StringComparison.OrdinalIgnoreCase) &&
                candidate.Port == accountUri.Port &&
                candidate.UserInfo.Length == 0 &&
                queryAllowed &&
                candidate.Fragment.Length == 0 &&
                candidate.AbsolutePath.StartsWith(accountPath, StringComparison.Ordinal) &&
                candidate.AbsolutePath.Length > accountPath.Length;
        }

        static bool AreQueriesEquivalent(string queryA, string queryB)
        {
            if (string.Equals(queryA, queryB, StringComparison.Ordinal))
            {
                return true;
            }

            string trimmedA = queryA.TrimStart('?');
            string trimmedB = queryB.TrimStart('?');
            if (trimmedA.Length == 0 || trimmedB.Length == 0)
            {
                return trimmedA.Length == trimmedB.Length;
            }

            List<KeyValuePair<string, string>> paramsA = ParseNormalizedQueryParameters(trimmedA);
            List<KeyValuePair<string, string>> paramsB = ParseNormalizedQueryParameters(trimmedB);
            if (paramsA.Count != paramsB.Count)
            {
                return false;
            }

            for (int i = 0; i < paramsA.Count; i++)
            {
                if (!string.Equals(paramsA[i].Key, paramsB[i].Key, StringComparison.Ordinal) ||
                    !string.Equals(paramsA[i].Value, paramsB[i].Value, StringComparison.Ordinal))
                {
                    return false;
                }
            }

            return true;
        }

        static List<KeyValuePair<string, string>> ParseNormalizedQueryParameters(string trimmedQuery)
        {
            string[] parts = trimmedQuery.Split('&');
            var result = new List<KeyValuePair<string, string>>(parts.Length);
            foreach (string part in parts)
            {
                int eq = part.IndexOf('=');
                string key = Uri.UnescapeDataString(eq >= 0 ? part.Substring(0, eq) : part);
                string value = eq >= 0 ? Uri.UnescapeDataString(part.Substring(eq + 1)) : string.Empty;
                result.Add(new KeyValuePair<string, string>(key, value));
            }

            result.Sort((a, b) =>
            {
                int keyComparison = StringComparer.Ordinal.Compare(a.Key, b.Key);
                return keyComparison != 0 ? keyComparison : StringComparer.Ordinal.Compare(a.Value, b.Value);
            });

            return result;
        }

        public string Name => this.blockBlobClient.Name;

        public Uri Uri => this.blockBlobClient.Uri;

        public async virtual Task<bool> ExistsAsync(CancellationToken cancellationToken = default)
        {
            return await this.Client.ExistsAsync(cancellationToken).DecorateFailure();
        }

        public async virtual Task<bool> DeleteIfExistsAsync(CancellationToken cancellationToken = default)
        {
            return await this.Client.DeleteIfExistsAsync(DeleteSnapshotsOption.IncludeSnapshots, cancellationToken: cancellationToken).DecorateFailure();
        }

        public async virtual Task<bool> IsLeasedAsync(CancellationToken cancellationToken = default)
        {
            BlobProperties properties = await this.Client.GetPropertiesAsync(cancellationToken: cancellationToken).DecorateFailure();
            return properties.LeaseState == LeaseState.Leased;
        }

        public async virtual Task UploadTextAsync(
            string content,
            string? leaseId = null,
            bool ifDoesntExist = false,
            CancellationToken cancellationToken = default)
        {
            BlobRequestConditions? conditions = null;
            if (ifDoesntExist)
            {
                conditions = new BlobRequestConditions { IfNoneMatch = ETag.All };
            }
            else if (leaseId != null)
            {
                conditions = new BlobRequestConditions { LeaseId = leaseId };
            }

            using var buffer = new MemoryStream(Encoding.UTF8.GetBytes(content), writable: false);
            await this.Client.UploadAsync(buffer, conditions: conditions, cancellationToken: cancellationToken).DecorateFailure();
        }

        public async virtual Task UploadFromByteArrayAsync(
            byte[] buffer,
            int index,
            int byteCount,
            CancellationToken cancellationToken = default)
        {
            using var stream = new MemoryStream(buffer, index, byteCount, writable: false);
            await this.Client.UploadAsync(stream, cancellationToken: cancellationToken).DecorateFailure();
        }

        public async virtual Task<Stream> OpenWriteAsync(CancellationToken cancellationToken = default)
        {
            try
            {
                return await this.Client.OpenWriteAsync(overwrite: true, cancellationToken: cancellationToken);
            }
            catch (RequestFailedException rfe)
            {
                throw new DurableTaskStorageException(rfe);
            }
        }

        public async virtual Task<string> DownloadTextAsync(CancellationToken cancellationToken = default)
        {
            using BlobDownloadStreamingResult result = await this.Client.DownloadStreamingAsync(cancellationToken: cancellationToken).DecorateFailure();

            using var reader = new StreamReader(result.Content, Encoding.UTF8);
            return await reader.ReadToEndAsync();
        }

        public async virtual Task DownloadToStreamAsync(
            MemoryStream target,
            CancellationToken cancellationToken = default)
        {
            await this.Client.DownloadToAsync(target, cancellationToken: cancellationToken).DecorateFailure();
        }

        public async virtual Task<BlobDownloadStreamingResult> DownloadStreamingAsync(CancellationToken cancellationToken = default)
        {
            return await this.Client.DownloadStreamingAsync(cancellationToken: cancellationToken).DecorateFailure();
        }

        public async virtual Task<string> AcquireLeaseAsync(
            TimeSpan leaseInterval,
            string leaseId,
            CancellationToken cancellationToken = default)
        {
            BlobLease lease = await this.Client
                .GetBlobLeaseClient(leaseId)
                .AcquireAsync(leaseInterval, cancellationToken: cancellationToken)
                .DecorateFailure();

            return lease.LeaseId;
        }

        public async virtual Task<string> ChangeLeaseAsync(
            string proposedLeaseId,
            string currentLeaseId,
            CancellationToken cancellationToken = default)
        {
            BlobLease lease = await this.Client
                .GetBlobLeaseClient(currentLeaseId)
                .ChangeAsync(proposedLeaseId, cancellationToken: cancellationToken)
                .DecorateFailure();

            return lease.LeaseId;
        }

        public async virtual Task RenewLeaseAsync(
            string leaseId,
            CancellationToken cancellationToken = default)
        {
            await this.Client
                .GetBlobLeaseClient(leaseId)
                .RenewAsync(cancellationToken: cancellationToken)
                .DecorateFailure();
        }

        public async virtual Task ReleaseLeaseAsync(
            string leaseId,
            CancellationToken cancellationToken = default)
        {
            await this.Client
                .GetBlobLeaseClient(leaseId)
                .ReleaseAsync(cancellationToken: cancellationToken)
                .DecorateFailure();
        }
    }
}
