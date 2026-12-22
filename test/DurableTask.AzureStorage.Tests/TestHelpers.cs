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
    using Azure;
    using Azure.Data.Tables;
    using Azure.Storage.Blobs;
    using Azure.Storage.Blobs.Models;
    using Azure.Storage.Blobs.Specialized;
    using Azure.Storage.Queues;
    using DurableTask.Core.Logging;
    using DurableTask.Core.Settings;
    using Microsoft.Extensions.Logging;
    using System;
    using System.Configuration;
    using System.Diagnostics;
    using System.Diagnostics.Tracing;
    using System.Threading.Tasks;

    static class TestHelpers
    {
        public static async Task CreateMigrationControlAsync(AzureStorageOrchestrationServiceSettings settings, Guid migrationId)
        {
            // Test setup creates the row before starting migration hosts.
            TrackingServiceClientProvider provider = settings.TrackingServiceClientProvider ?? settings.StorageAccountClientProvider!;
            TableClient control = provider.Table.CreateClient(provider.Table.CreateOptions()).GetTableClient(settings.TaskHubName + "MigrationCtrl");
            await control.CreateIfNotExistsAsync();
            TableEntity row = new(string.Empty, migrationId.ToString("D"))
            {
                ["MigrationId"] = migrationId,
                ["IsDraining"] = false,
                ["AccessExpiresAt"] = DateTimeOffset.FromUnixTimeSeconds(0),
            };
            try
            {
                await control.AddEntityAsync(row);
            }
            catch (RequestFailedException exception) when (exception.Status == 409 && exception.ErrorCode == "EntityAlreadyExists")
            {
                // Preserve an existing row when setup is retried.
            }
        }

        public static async Task DeleteMigrationResourcesAsync(AzureStorageOrchestrationServiceSettings settings)
        {
            StorageAccountClientProvider provider = settings.StorageAccountClientProvider!;
            QueueServiceClient queues = provider.Queue.CreateClient(provider.Queue.CreateOptions());
            for (int index = 0; index < settings.PartitionCount; index++)
            {
                string name = AzureStorageOrchestrationService.GetModifiedInstancesQueueName(settings.TaskHubName, index);
                await queues.GetQueueClient(name).DeleteIfExistsAsync();
            }

            TrackingServiceClientProvider tracking = settings.TrackingServiceClientProvider ?? provider;
            TableClient control = tracking.Table.CreateClient(tracking.Table.CreateOptions()).GetTableClient(settings.TaskHubName + "MigrationCtrl");
            await control.DeleteAsync();
        }

        public static async Task<DateTimeOffset> BeginMigrationDrainAsync(AzureStorageOrchestrationServiceSettings settings, Guid migrationId)
        {
            TrackingServiceClientProvider provider = settings.TrackingServiceClientProvider ?? settings.StorageAccountClientProvider!;
            AzureStorageMigration migration = new(provider.Table.CreateClient(provider.Table.CreateOptions()), settings.TaskHubName);
            await CreateMigrationControlAsync(settings, migrationId);
            while (true)
            {
                AzureStorageMigration.Gate gate = await migration.ReadAsync(default, migrationId)
                    ?? throw new InvalidOperationException("Migration gate disappeared. Source access cannot be restored.");
                if (gate.IsMigrationEnding)
                {
                    return gate.AccessExpiresAt;
                }
                gate.IsMigrationEnding = true;
                if (await migration.TryUpdateAsync(gate, default))
                {
                    return gate.AccessExpiresAt;
                }
            }
        }

        public static TestOrchestrationHost GetTestOrchestrationHost(
            bool enableExtendedSessions,
            int extendedSessionTimeoutInSeconds = 30,
            bool fetchLargeMessages = true,
            bool allowReplayingTerminalInstances = false,
            VersioningSettings? versioningSettings = null,
            Action<AzureStorageOrchestrationServiceSettings>? modifySettingsAction = null)
        {
            AzureStorageOrchestrationServiceSettings settings = GetTestAzureStorageOrchestrationServiceSettings(
                enableExtendedSessions,
                extendedSessionTimeoutInSeconds,
                fetchLargeMessages,
                allowReplayingTerminalInstances);
            // Give the caller a chance to make test-specific changes to the settings
            modifySettingsAction?.Invoke(settings);

            return new TestOrchestrationHost(settings, versioningSettings);
        }

        public static AzureStorageOrchestrationServiceSettings GetTestAzureStorageOrchestrationServiceSettings(
            bool enableExtendedSessions,
            int extendedSessionTimeoutInSeconds = 30,
            bool fetchLargeMessages = true,
            bool allowReplayingTerminalInstances = false)
        {
            string storageConnectionString = GetTestStorageAccountConnectionString();

            var loggerFactory = LoggerFactory.Create(builder =>
            {
                builder.AddConsole().SetMinimumLevel(LogLevel.Warning);
            });

            var settings = new AzureStorageOrchestrationServiceSettings
            {
                ExtendedSessionIdleTimeout = TimeSpan.FromSeconds(extendedSessionTimeoutInSeconds),
                ExtendedSessionsEnabled = enableExtendedSessions,
                FetchLargeMessageDataEnabled = fetchLargeMessages,
                StorageAccountClientProvider = new StorageAccountClientProvider(storageConnectionString),
                TaskHubName = GetTestTaskHubName(),
                AllowReplayingTerminalInstances = allowReplayingTerminalInstances,

                // Setting up a logger factory to enable the new DurableTask.Core logs
                LoggerFactory = loggerFactory,
            };

            return settings;
        }

        public static async Task BreakAppLeaseAsync(string taskHubName)
        {
            BlobContainerClient container = new(
                GetTestStorageAccountConnectionString(),
                taskHubName.ToLowerInvariant() + "-applease");
            if (await container.ExistsAsync())
            {
                BlobContainerProperties properties = (await container.GetPropertiesAsync()).Value;
                if (properties.LeaseStatus == LeaseStatus.Locked)
                {
                    await container.GetBlobLeaseClient().BreakAsync(TimeSpan.Zero);
                }
            }
        }

        public static string GetTestStorageAccountConnectionString()
        {
            string? storageConnectionString = GetTestSetting("StorageConnectionString");
            if (string.IsNullOrEmpty(storageConnectionString))
            {
                storageConnectionString = "UseDevelopmentStorage=true";
            }

            return storageConnectionString!;
        }

        public static string GetTestTaskHubName()
        {
            string? taskHubName = GetTestSetting("TaskHubName");
            return taskHubName ?? "test";
        }

        static string? GetTestSetting(string name)
        {
            return Environment.GetEnvironmentVariable("DurableTaskTest" + name);
        }

        public static async Task WaitFor(Func<bool> condition, TimeSpan timeout)
        {
            Stopwatch timer = Stopwatch.StartNew();
            do
            {
                bool result = condition();
                if (result)
                {
                    return;
                }

                await Task.Delay(TimeSpan.FromMilliseconds(100));

            } while (timer.Elapsed < timeout);

            throw new TimeoutException("Timed out waiting for condition to be true.");
        }

        public static void Await(this Task task) => task.GetAwaiter().GetResult();

        public static T Await<T>(this Task<T> task) => task.GetAwaiter().GetResult();
    }
}
