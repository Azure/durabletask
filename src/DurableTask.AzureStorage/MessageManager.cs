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

namespace DurableTask.AzureStorage
{
    using System;
    using System.IO;
    using System.IO.Compression;
    using System.Linq;
    using System.Reflection;
#if !NETSTANDARD2_0
    using System.Runtime.Serialization;
#endif
    using System.Text;
    using System.Threading;
    using System.Threading.Tasks;
    using Azure;
    using Azure.Storage.Blobs;
    using Azure.Storage.Blobs.Models;
    using Azure.Storage.Blobs.Specialized;
    using Azure.Storage.Queues.Models;
    using DurableTask.AzureStorage.Storage;
    using Newtonsoft.Json;
#if NETSTANDARD2_0
    using Newtonsoft.Json.Serialization;
#endif

    /// <summary>
    /// The message manager for messages from MessageData, and DynamicTableEntities
    /// </summary>
    class MessageManager
    {
        // Use 45 KB, as the Storage SDK will base64 encode the message,
        // increasing the size by a factor of 4/3.
        const int MaxStorageQueuePayloadSizeInBytes = 45 * 1024; // 45KB
        const int DefaultBufferSize = 64 * 2014; // 64KB

        readonly AzureStorageOrchestrationServiceSettings settings;
        readonly AzureStorageClient azureStorageClient;
        readonly BlobContainer blobContainer;
        readonly JsonSerializerSettings taskMessageSerializerSettings;
        readonly JsonSerializer serializer;

        bool containerInitialized;

        public MessageManager(
            AzureStorageOrchestrationServiceSettings settings,
            AzureStorageClient azureStorageClient,
            string blobContainerName)
        {
            this.settings = settings;
            this.azureStorageClient = azureStorageClient;
            this.blobContainer = this.azureStorageClient.GetBlobContainerReference(blobContainerName);
            this.taskMessageSerializerSettings = new JsonSerializerSettings
            {
                TypeNameHandling = TypeNameHandling.Objects,
#if NETSTANDARD2_0
                SerializationBinder = new TypeNameSerializationBinder(settings.CustomMessageTypeBinder),
#else
                Binder = new TypeNameSerializationBinder(settings.CustomMessageTypeBinder),
#endif
            };

            if (this.settings.UseDataContractSerialization)
            {
                this.taskMessageSerializerSettings.Converters.Add(new DataContractJsonConverter());
            }

            // We _need_ to create the Json serializer after providing the data converter,
            // otherwise the converters will be ignored.
            this.serializer = JsonSerializer.Create(taskMessageSerializerSettings);

        }

        public async Task<bool> EnsureContainerAsync(CancellationToken cancellationToken = default)
        {
            bool created = false;

            if (!this.containerInitialized)
            {
                created = await this.blobContainer.CreateIfNotExistsAsync(cancellationToken);
                this.containerInitialized = true;
            }

            return created;
        }

        public async Task<bool> DeleteContainerAsync(CancellationToken cancellationToken = default)
        {
            bool deleted = await this.blobContainer.DeleteIfExistsAsync(cancellationToken: cancellationToken);
            this.containerInitialized = false;
            return deleted;
        }

        public async Task<string> SerializeMessageDataAsync(MessageData messageData, CancellationToken cancellationToken = default)
        {
            string rawContent = Utils.SerializeToJson(serializer, messageData);
            messageData.TotalMessageSizeBytes = Encoding.UTF8.GetByteCount(rawContent);
            MessageFormatFlags messageFormat = this.GetMessageFormatFlags(messageData);

            if (messageFormat != MessageFormatFlags.InlineJson)
            {
                // Get Compressed bytes and upload the full message to blob storage.
                byte[] messageBytes = Encoding.UTF8.GetBytes(rawContent);
                string blobName = this.GetNewLargeMessageBlobName(messageData);
                messageData.CompressedBlobName = blobName;
                await this.CompressAndUploadAsBytesAsync(messageBytes, blobName, cancellationToken);

                // Create a "wrapper" message which has the blob name but not a task message.
                var wrapperMessageData = new MessageData { CompressedBlobName = blobName };
                return Utils.SerializeToJson(serializer, wrapperMessageData);
            }

            return rawContent;
        }

        /// <summary>
        /// If the message is a reference in this task hub's large-message container, retrieve it from blob storage.
        /// Otherwise returns the message as is.
        /// </summary>
        /// <param name="message">The message to be fetched if it is a large-message reference.</param>
        /// <param name="cancellationToken">A token used for canceling the operation.</param>
        /// <returns>Actual string representation of message.</returns>
        public async Task<string> FetchLargeMessageIfNecessary(string message, CancellationToken cancellationToken = default)
        {
            if (this.TryGetLargeMessageReference(message, out _, out Blob blob))
            {
                return await DownloadAndDecompressAsBytesAsync(blob, cancellationToken);
            }
            else
            {
                return message;
            }
        }

        internal bool TryGetLargeMessageReference(string messagePayload, out Uri blobUrl)
        {
            return this.TryGetLargeMessageReference(messagePayload, out blobUrl, out _);
        }

        private bool TryGetLargeMessageReference(string messagePayload, out Uri blobUrl, out Blob blob)
        {
            if (Uri.IsWellFormedUriString(messagePayload, UriKind.Absolute) &&
                Uri.TryCreate(messagePayload, UriKind.Absolute, out Uri candidate))
            {
                Uri containerUri = this.blobContainer.GetBlobContainerUri();
                if (IsInLargeMessageContainer(candidate, containerUri))
                {
                    string blobName = new BlobUriBuilder(candidate).BlobName;
                    if (!Blob.HasTraversalSegment(blobName))
                    {
                        try
                        {
                            Blob candidateBlob = this.blobContainer.GetBlobReference(blobName);

                            // SDK decoding and URI reconstruction must not change the allowed storage scope.
                            if (Blob.IsSdkClientInContainer(candidateBlob.Uri, containerUri))
                            {
                                blobUrl = candidate;
                                blob = candidateBlob;
                                return true;
                            }
                        }
                        catch (ArgumentException)
                        {
                            // Treat references that fail container confinement as out of scope.
                        }
                    }
                }
            }

            blobUrl = null;
            blob = null;
            return false;
        }

        private static bool IsInLargeMessageContainer(Uri candidate, Uri containerUri)
        {
            return Blob.IsInContainer(candidate, containerUri);
        }

        public async Task<MessageData> DeserializeQueueMessageAsync(QueueMessage queueMessage, string queueName, CancellationToken cancellationToken = default)
        {
            // No matter what the queue client encoding is (Base64 or UTF8),
            // we should always successfully get the string here.
            string bodyAsString = queueMessage.Body.ToString();
            MessageData envelope = null;

            try
            {
                // Check if the message starts with '{' which indicates it's a JSON message
                // If so, deserialize it directly. Otherwise, try Base64 decoding strategy.
                if (bodyAsString.StartsWith("{"))
                {
                    envelope = this.DeserializeMessageData(bodyAsString);
                }
                else
                {
                    // The message we got is not a valid json message (doesn't start with '{').
                    // This could happen in the case where our queue client is UTF8 encoding 
                    // while receiving a message sent by a Base64 queue client.
                    // So we try to re-decode it as Base64.
                    byte[] decodedBytes = Convert.FromBase64String(bodyAsString);
                    string decodedMessage = Encoding.UTF8.GetString(decodedBytes);
                    envelope = this.DeserializeMessageData(decodedMessage);
                }
            }
            catch (Exception ex)
            {
                // Note: For a Base64 queue client, it is supposed to always receive a Base64-encoded queue message.
                // Becasue error handling for the case where a Base64 queue client receives a UTF8 message is implemented in AzureStorageClient.cs.
                // This exception catch block handles any other unexpected errors during deserialization.
                this.azureStorageClient.Settings.Logger.GeneralWarning(
                    this.azureStorageClient.QueueAccountName,
                    this.azureStorageClient.Settings.TaskHubName,
                    $"Failed to process message. MessageId: {queueMessage.MessageId}, Error: {ex.Message}");
                throw;
            }

            if (envelope == null)
            {
                throw new InvalidOperationException($"Failed to deserialize message {queueMessage.MessageId}");
            }

            if (!string.IsNullOrEmpty(envelope.CompressedBlobName))
            {
                string decompressedMessage = await this.DownloadAndDecompressAsBytesAsync(envelope.CompressedBlobName, cancellationToken);
                envelope = this.DeserializeMessageData(decompressedMessage);
                envelope.MessageFormat = MessageFormatFlags.StorageBlob;
                envelope.TotalMessageSizeBytes = Encoding.UTF8.GetByteCount(decompressedMessage);
            }
            else
            {
                envelope.TotalMessageSizeBytes = Encoding.UTF8.GetByteCount(bodyAsString);
            }

            envelope.OriginalQueueMessage = queueMessage;
            envelope.QueueName = queueName;
            return envelope;
        }

        internal MessageData DeserializeMessageData(string json)
        {
            return Utils.DeserializeFromJson<MessageData>(this.serializer, json);
        }

        public async Task CompressAndUploadAsBytesAsync(byte[] payloadBuffer, string blobName, CancellationToken cancellationToken = default)
        {
            Blob.ValidateBlobName(blobName, nameof(blobName));
            await this.EnsureContainerAsync(cancellationToken);

            Blob blob = this.blobContainer.GetBlobReference(blobName);
            using Stream blobStream = await blob.OpenWriteAsync(cancellationToken);
            using GZipStream compressedBlobStream = new GZipStream(blobStream, CompressionLevel.Optimal);
            using MemoryStream payloadStream = new MemoryStream(payloadBuffer);

            try
            {
                // Note: 81920 bytes or 80 KB is the default value used by CopyToAsync
                await payloadStream.CopyToAsync(compressedBlobStream, bufferSize: 81920, cancellationToken: cancellationToken);
                await compressedBlobStream.FlushAsync(cancellationToken);
                await blobStream.FlushAsync(cancellationToken);
            }
            catch (RequestFailedException rfe)
            {
                throw new DurableTaskStorageException(rfe);
            }
        }

        public async Task<string> DownloadAndDecompressAsBytesAsync(string blobName, CancellationToken cancellationToken = default)
        {
            Blob.ValidateBlobName(blobName, nameof(blobName));
            await this.EnsureContainerAsync(cancellationToken);

            Blob blob = this.blobContainer.GetBlobReference(blobName);
            return await DownloadAndDecompressAsBytesAsync(blob, cancellationToken);
        }

        /// <summary>
        /// Resolves a persisted history <c>*BlobName</c> written by an earlier version whose SDK
        /// normalization stayed strictly inside this task hub's large-message container (for example,
        /// <c>./history-...</c> for an instance ID of <c>.</c>), without relaxing runtime validation.
        /// </summary>
        internal bool TryResolveLegacyHistoryBlobName(string blobName, string expectedPartitionKey, out string resolvedBlobName)
        {
            if (!string.IsNullOrEmpty(blobName) && !Blob.HasTraversalSegment(blobName))
            {
                resolvedBlobName = blobName;
                return true;
            }

            if (!string.IsNullOrEmpty(blobName) &&
                !string.IsNullOrEmpty(expectedPartitionKey) &&
                blobName.StartsWith(expectedPartitionKey + "/history-", StringComparison.Ordinal))
            {
                Uri containerUri = this.blobContainer.GetBlobContainerUri();
                var legacyContainer = new BlobContainerClient(containerUri);
                Uri resolvedUri = new Uri(legacyContainer.GetBlockBlobClient(blobName).Uri.AbsoluteUri);
                if (Blob.IsSdkClientInContainer(resolvedUri, containerUri))
                {
                    string canonicalBlobName = new BlobUriBuilder(resolvedUri).BlobName;
                    if (!string.IsNullOrEmpty(canonicalBlobName) && !Blob.HasTraversalSegment(canonicalBlobName))
                    {
                        resolvedBlobName = canonicalBlobName;
                        return true;
                    }
                }
            }

            resolvedBlobName = null;
            return false;
        }

        public Task<string> DownloadAndDecompressAsBytesAsync(Uri blobUri, CancellationToken cancellationToken = default)
        {
            if (blobUri == null || !this.TryGetLargeMessageReference(blobUri.OriginalString, out _, out Blob blob))
            {
                throw new ArgumentException("Blob must belong to this task hub's large-message container.", nameof(blobUri));
            }

            return DownloadAndDecompressAsBytesAsync(blob, cancellationToken);
        }

        public Task<bool> DeleteBlobAsync(string blobName, CancellationToken cancellationToken = default)
        {
            Blob.ValidateBlobName(blobName, nameof(blobName));
            Blob blob = this.blobContainer.GetBlobReference(blobName);
            return blob.DeleteIfExistsAsync(cancellationToken);
        }

        private async Task<string> DownloadAndDecompressAsBytesAsync(Blob blob, CancellationToken cancellationToken = default)
        {
            try
            {
                using BlobDownloadStreamingResult result = await blob.DownloadStreamingAsync(cancellationToken);
                using GZipStream decompressedBlobStream = new GZipStream(result.Content, CompressionMode.Decompress);
                using StreamReader reader = new StreamReader(decompressedBlobStream, Encoding.UTF8);

                return await reader.ReadToEndAsync();
            }
            catch (Exception)
            {
                this.settings.Logger.GeneralWarning(
                    this.azureStorageClient.BlobAccountName,
                    this.settings.TaskHubName,
                    $"Failed to download or decompress blob {blob.Name}.");

                throw;
            }
        }

        public string GetBlobUrl(string blobName)
        {
            Blob.ValidateBlobName(blobName, nameof(blobName));
            string baseUri = this.blobContainer.GetBlobContainerUri().GetLeftPart(UriPartial.Path).TrimEnd('/');

            return $"{baseUri}/{EscapeBlobNamePreservingSlashes(blobName)}";
        }

        public MessageFormatFlags GetMessageFormatFlags(MessageData messageData)
        {
            MessageFormatFlags messageFormatFlags = MessageFormatFlags.InlineJson;

            if (messageData.TotalMessageSizeBytes > MaxStorageQueuePayloadSizeInBytes)
            {
                messageFormatFlags = MessageFormatFlags.StorageBlob;
            }

            return messageFormatFlags;
        }

        public async Task UploadToBlobAsync(byte[] data, int dataByteCount, string blobName, CancellationToken cancellationToken = default)
        {
            Blob.ValidateBlobName(blobName, nameof(blobName));
            await this.EnsureContainerAsync(cancellationToken);

            Blob blob = this.blobContainer.GetBlobReference(blobName);
            await blob.UploadFromByteArrayAsync(data, 0, dataByteCount, cancellationToken);
        }

        public string GetNewLargeMessageBlobName(MessageData message)
        {
            string instanceId = message.TaskMessage.OrchestrationInstance.InstanceId;
            string eventType = message.TaskMessage.Event.EventType.ToString();
            string activityId = message.ActivityId.ToString("N");

            string blobName = $"{instanceId}/message-{activityId}-{eventType}.json.gz";
            Blob.ValidateBlobName(blobName, nameof(message));
            return blobName;
        }

        public Task<int> DeleteLargeMessageBlobs(string sanitizedInstanceId, CancellationToken cancellationToken = default)
        {
            return this.DeleteLargeMessageBlobs(sanitizedInstanceId, directChildrenOnly: false, cancellationToken);
        }

        internal async Task<int> DeleteLargeMessageBlobs(string prefix, bool directChildrenOnly, CancellationToken cancellationToken = default)
        {
            int storageOperationCount = 0;

            try
            {
                await foreach (Page<Blob> page in this.blobContainer.ListBlobsAsync(prefix, cancellationToken).AsPages())
                {
                    storageOperationCount++;

                    Blob[] selected = directChildrenOnly
                        ? page.Values.Where(b =>
                            b.Name.StartsWith(prefix, StringComparison.Ordinal) &&
                            b.Name.IndexOf('/', prefix.Length) < 0).ToArray()
                        : page.Values.ToArray();

                    await Task.WhenAll(selected.Select(b => b.DeleteIfExistsAsync(cancellationToken)));

                    storageOperationCount += selected.Length;
                }

                // Count the list operation even if no blobs found (the initial list request still happened)
                if (storageOperationCount == 0)
                {
                    storageOperationCount = 1;
                }
            }
            catch (DurableTaskStorageException ex) when (ex.HttpStatusCode == 404)
            {
                // Container does not exist; nothing to delete.
                storageOperationCount = 1;
            }
            catch (Azure.RequestFailedException ex) when (ex.Status == 404)
            {
                // Container does not exist; nothing to delete.
                storageOperationCount = 1;
            }

            return storageOperationCount;
        }

        /// Escapes a blob name for safe inclusion in a URI while preserving path structure.
        static string EscapeBlobNamePreservingSlashes(string blobName)
        {
            return string.Join("/", blobName.Split('/').Select(Uri.EscapeDataString));
        }
    }

#if NETSTANDARD2_0
    class TypeNameSerializationBinder : ISerializationBinder
    {
        readonly ICustomTypeBinder customBinder;
        public TypeNameSerializationBinder(ICustomTypeBinder customBinder) 
        {
            this.customBinder = customBinder;
        }

        public void BindToName(Type serializedType, out string assemblyName, out string typeName)
        {
            TypeNameSerializationHelper.BindToName(customBinder, serializedType, out assemblyName, out typeName);
        }

        // CodeQL [SM05220] False positive: customer-owned Storage is inside the DTFx trust boundary.
        public Type BindToType(string assemblyName, string typeName)
        {
            return TypeNameSerializationHelper.BindToType(customBinder, assemblyName, typeName);
        }
    }
#else
    class TypeNameSerializationBinder : SerializationBinder
    {
        readonly ICustomTypeBinder customBinder;
        public TypeNameSerializationBinder(ICustomTypeBinder customBinder)
        {
            this.customBinder = customBinder;
        }

        public override void BindToName(Type serializedType, out string assemblyName, out string typeName)
        {
            TypeNameSerializationHelper.BindToName(customBinder, serializedType, out assemblyName, out typeName);
        }

        // CodeQL [SM05220] False positive: customer-owned Storage is inside the DTFx trust boundary.
        public override Type BindToType(string assemblyName, string typeName)
        {
            return TypeNameSerializationHelper.BindToType(customBinder, assemblyName, typeName);
        }
    }
#endif
    static class TypeNameSerializationHelper
    {
        static readonly Assembly DurableTaskCore = typeof(DurableTask.Core.TaskMessage).Assembly;
        static readonly Assembly DurableTaskAzureStorage = typeof(AzureStorageOrchestrationService).Assembly;

        public static void BindToName(ICustomTypeBinder customBinder, Type serializedType, out string assemblyName, out string typeName)
        {
            if (customBinder != null)
            {
                customBinder.BindToName(serializedType, out assemblyName, out typeName);
            }
            else
            {
                assemblyName = null;
                typeName = serializedType.FullName;
            }
        }

        public static Type BindToType(ICustomTypeBinder customBinder, string assemblyName, string typeName)
        {
            if (typeName.StartsWith("DurableTask.Core"))
            {
                return DurableTaskCore.GetType(typeName, throwOnError: true);
            }
            else if (typeName.StartsWith("DurableTask.AzureStorage"))
            {
                return DurableTaskAzureStorage.GetType(typeName, throwOnError: true);
            }

            return customBinder?.BindToType(assemblyName, typeName) ?? Type.GetType(typeName, throwOnError: true);
        }
    }
}
