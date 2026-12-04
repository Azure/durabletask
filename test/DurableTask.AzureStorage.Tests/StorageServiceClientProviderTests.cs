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
namespace DurableTask.AzureStorage.Tests
{
    using System;
    using System.Threading;
    using System.Threading.Tasks;
    using Azure.Core;
    using Azure.Data.Tables;
    using Azure.Storage.Blobs;
    using Azure.Storage.Queues;
    using DurableTask.AzureStorage.Storage;
    using Microsoft.VisualStudio.TestTools.UnitTesting;

    [TestClass]
    public class StorageServiceClientProviderTests
    {
        [DataTestMethod]
        [DataRow("blob", false)]
        [DataRow("blob", true)]
        [DataRow("queue", false)]
        [DataRow("queue", true)]
        [DataRow("table", false)]
        [DataRow("table", true)]
        public void TokenProvider_ExposesTheSuppliedCredential(string service, bool useAccountName)
        {
            // 1. Create a provider with an explicit credential and options.
            TestCredential credential = new TestCredential();
            Uri endpoint = new Uri($"https://account.{service}.core.windows.net");
            switch (service)
            {
                case "blob":
                    BlobClientOptions blobOptions = new BlobClientOptions();
                    IStorageServiceClientProvider<BlobServiceClient, BlobClientOptions> blobs = useAccountName
                        ? StorageServiceClientProvider.ForBlob("account", credential, blobOptions)
                        : StorageServiceClientProvider.ForBlob(endpoint, credential, blobOptions);
                    AssertProvider(blobs, blobOptions, credential);
                    break;
                case "queue":
                    QueueClientOptions queueOptions = new QueueClientOptions();
                    IStorageServiceClientProvider<QueueServiceClient, QueueClientOptions> queues = useAccountName
                        ? StorageServiceClientProvider.ForQueue("account", credential, queueOptions)
                        : StorageServiceClientProvider.ForQueue(endpoint, credential, queueOptions);
                    AssertProvider(queues, queueOptions, credential);
                    break;
                case "table":
                    TableClientOptions tableOptions = new TableClientOptions();
                    IStorageServiceClientProvider<TableServiceClient, TableClientOptions> tables = useAccountName
                        ? StorageServiceClientProvider.ForTable("account", credential, tableOptions)
                        : StorageServiceClientProvider.ForTable(endpoint, credential, tableOptions);
                    AssertProvider(tables, tableOptions, credential);
                    break;
                default:
                    throw new ArgumentOutOfRangeException(nameof(service));
            }
        }

        [DataTestMethod]
        [DataRow("blob")]
        [DataRow("queue")]
        [DataRow("table")]
        public void ConnectionStringProvider_HasNoTokenCredential(string service)
        {
            // 1. Keep connection-string clients on their existing authentication path.
            const string connectionString = "UseDevelopmentStorage=true";
            switch (service)
            {
                case "blob":
                    BlobClientOptions blobOptions = new BlobClientOptions();
                    AssertProvider(StorageServiceClientProvider.ForBlob(connectionString, blobOptions), blobOptions, null);
                    break;
                case "queue":
                    QueueClientOptions queueOptions = new QueueClientOptions();
                    AssertProvider(StorageServiceClientProvider.ForQueue(connectionString, queueOptions), queueOptions, null);
                    break;
                case "table":
                    TableClientOptions tableOptions = new TableClientOptions();
                    AssertProvider(StorageServiceClientProvider.ForTable(connectionString, tableOptions), tableOptions, null);
                    break;
                default:
                    throw new ArgumentOutOfRangeException(nameof(service));
            }
        }

        [DataTestMethod]
        [DataRow(0, false)]
        [DataRow(0, true)]
        [DataRow(1, false)]
        [DataRow(1, true)]
        [DataRow(2, false)]
        [DataRow(2, true)]
        public void OptionsFactory_PreservesOrdinarySharingAndCreatesFreshMigrationOptions(int endpointKind, bool customOptions)
        {
            // 1. Use defaults or a factory with a custom service version and retry limit.
            const string connection = "UseDevelopmentStorage=true";
            TestCredential credential = new();
            Uri endpoint = new("https://account.core.windows.net");
            static BlobClientOptions blobs() => new(BlobClientOptions.ServiceVersion.V2023_11_03) { Retry = { MaxRetries = 7 } };
            static QueueClientOptions queues() => new() { Retry = { MaxRetries = 7 } };
            static TableClientOptions tables() => new() { Retry = { MaxRetries = 7 } };

            IStorageServiceClientProvider<BlobServiceClient, BlobClientOptions> blobProvider = endpointKind switch
            {
                0 => customOptions ? StorageServiceClientProvider.ForBlobWithOptionsFactory(connection, blobs) : StorageServiceClientProvider.ForBlob(connection),
                1 => customOptions ? StorageServiceClientProvider.ForBlobWithOptionsFactory("account", credential, blobs) : StorageServiceClientProvider.ForBlob("account", credential, null),
                _ => customOptions ? StorageServiceClientProvider.ForBlobWithOptionsFactory(endpoint, credential, blobs) : StorageServiceClientProvider.ForBlob(endpoint, credential, null),
            };
            IStorageServiceClientProvider<QueueServiceClient, QueueClientOptions> queueProvider = endpointKind switch
            {
                0 => customOptions ? StorageServiceClientProvider.ForQueueWithOptionsFactory(connection, queues) : StorageServiceClientProvider.ForQueue(connection),
                1 => customOptions ? StorageServiceClientProvider.ForQueueWithOptionsFactory("account", credential, queues) : StorageServiceClientProvider.ForQueue("account", credential, null),
                _ => customOptions ? StorageServiceClientProvider.ForQueueWithOptionsFactory(endpoint, credential, queues) : StorageServiceClientProvider.ForQueue(endpoint, credential, null),
            };
            IStorageServiceClientProvider<TableServiceClient, TableClientOptions> tableProvider = endpointKind switch
            {
                0 => customOptions ? StorageServiceClientProvider.ForTableWithOptionsFactory(connection, tables) : StorageServiceClientProvider.ForTable(connection),
                1 => customOptions ? StorageServiceClientProvider.ForTableWithOptionsFactory("account", credential, tables) : StorageServiceClientProvider.ForTable("account", credential, null),
                _ => customOptions ? StorageServiceClientProvider.ForTableWithOptionsFactory(endpoint, credential, tables) : StorageServiceClientProvider.ForTable(endpoint, credential, null),
            };

            // 2. Ordinary calls keep their sharing behavior; migration gets separate options.
            AssertFreshOptions(blobProvider, customOptions, endpointKind == 0 ? null : credential);
            AssertFreshOptions(queueProvider, customOptions, endpointKind == 0 ? null : credential);
            AssertFreshOptions(tableProvider, customOptions, endpointKind == 0 ? null : credential);

            if (customOptions)
            {
                Assert.AreEqual(BlobClientOptions.ServiceVersion.V2023_11_03, blobProvider.CreateOptions().Version);
            }
        }

        [TestMethod]
        public void Migration_RejectsSharedOptionsWithoutChangingTheirRetrySettings()
        {
            // 1. The existing overload still supports ordinary clients with shared options.
            const string connection = "UseDevelopmentStorage=true";
            BlobClientOptions options = new() { Retry = { MaxRetries = 7 } };
            AzureStorageOrchestrationServiceSettings settings = new()
            {
                StorageAccountClientProvider = new StorageAccountClientProvider(
                    StorageServiceClientProvider.ForBlob(connection, options),
                    StorageServiceClientProvider.ForQueue(connection),
                    StorageServiceClientProvider.ForTable(connection)),
            };
            _ = new AzureStorageClient(settings);

            // 2. Migration requires fresh options instead of adding policies to the shared object.
            InvalidOperationException error = Assert.ThrowsException<InvalidOperationException>(() => AzureStorageClient.Create(settings, Guid.NewGuid()));
            StringAssert.Contains(error.Message, "options factory");
            Assert.AreEqual(7, options.Retry.MaxRetries);
        }

        static void AssertFreshOptions<TClient, TOptions>(
            IStorageServiceClientProvider<TClient, TOptions> provider,
            bool customOptions,
            TokenCredential? credential)
            where TOptions : ClientOptions
        {
            TOptions first = provider.CreateOptions();
            int retries = first.Retry.MaxRetries;
            first.Retry.MaxRetries = 0;
            TOptions second = provider.CreateOptions();
            if (customOptions)
            {
                Assert.AreNotSame(first, second);
                Assert.AreEqual(7, second.Retry.MaxRetries);
            }
            else
            {
                Assert.AreSame(first, second);
                Assert.AreEqual(0, second.Retry.MaxRetries);
            }

            TOptions fresh = provider.CreateFreshOptions();
            Assert.AreNotSame(first, fresh);
            Assert.AreNotSame(fresh, provider.CreateFreshOptions());
            Assert.AreEqual(customOptions ? 7 : retries, fresh.Retry.MaxRetries);
            Assert.AreSame(credential, ((IStorageTokenCredentialProvider)provider).TokenCredential);
            Assert.IsNotNull(provider.CreateClient(fresh));
        }

        [TestMethod]
        public void CustomProvider_DoesNotRequireTheOptionalInterface()
        {
            // 1. Implement only the existing client-provider contract.
            IStorageServiceClientProvider<object, TableClientOptions> provider = new CustomProvider();

            // 2. Client creation still works without exposing a credential.
            Assert.IsFalse(provider is IStorageTokenCredentialProvider);
            Assert.IsNotNull(provider.CreateClient(provider.CreateOptions()));
            Assert.AreNotSame(provider.CreateOptions(), provider.CreateFreshOptions());
        }

        static void AssertProvider<TClient, TOptions>(
            IStorageServiceClientProvider<TClient, TOptions> provider,
            TOptions options,
            TokenCredential? credential)
            where TOptions : ClientOptions
        {
            // 2. Keep the same credential and options, and continue creating clients.
            Assert.IsInstanceOfType<IStorageTokenCredentialProvider>(provider);
            Assert.AreSame(credential, ((IStorageTokenCredentialProvider)provider).TokenCredential);
            Assert.AreSame(options, provider.CreateOptions());
            Assert.IsNotNull(provider.CreateClient(options));
        }

        sealed class TestCredential : TokenCredential
        {
            public override AccessToken GetToken(TokenRequestContext requestContext, CancellationToken cancellationToken) =>
                throw new InvalidOperationException("Creating a provider must not request a token.");

            public override ValueTask<AccessToken> GetTokenAsync(TokenRequestContext requestContext, CancellationToken cancellationToken) =>
                throw new InvalidOperationException("Creating a provider must not request a token.");
        }

        sealed class CustomProvider : IStorageServiceClientProvider<object, TableClientOptions>
        {
            public object CreateClient(TableClientOptions options) => new object();
            public TableClientOptions CreateOptions() => new TableClientOptions();
        }
    }
}
