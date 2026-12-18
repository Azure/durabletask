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
    using System.Collections.Concurrent;
    using System.Threading.Tasks;
    using Azure.Data.Tables;
    using Azure.Storage.Queues;
    using DurableTask.AzureStorage.Messaging;
    using DurableTask.AzureStorage.Monitoring;
    using DurableTask.Core;
    using DurableTask.Core.Entities;
    using Microsoft.VisualStudio.TestTools.UnitTesting;

    [TestClass]
    public class MigrationServiceTests
    {
        readonly Guid migrationId = Guid.NewGuid();
        readonly AzureStorageOrchestrationServiceSettings settings = new()
        {
            TaskHubName = $"migration{Guid.NewGuid():N}",
            StorageAccountClientProvider = new StorageAccountClientProvider(TestHelpers.GetTestStorageAccountConnectionString()),
            PartitionCount = 1,
        };

        [TestInitialize]
        public Task InitializeAsync() => TestHelpers.CreateMigrationControlAsync(this.settings, this.migrationId);

        [TestCleanup]
        public async Task CleanupAsync()
        {
            using AzureStorageOrchestrationService cleanup = new(this.settings);
            await cleanup.DeleteAsync();
            StorageAccountClientProvider provider = this.settings.StorageAccountClientProvider!;
            TableClient control = provider.Table.CreateClient(provider.Table.CreateOptions()).GetTableClient(this.settings.TaskHubName + "MigrationCtrl");
            await control.DeleteAsync();
        }

        [DataTestMethod]
        [DataRow(false, false)]
        [DataRow(true, false)]
        [DataRow(true, true)]
        public async Task StartDuringDrain_RejectsRequestsAndSkipsQueueListeners(
            bool hubAlreadyCreated,
            bool separateEntityQueue)
        {
            // 1. Keep an entity client that was created before drain.
            this.settings.UseSeparateQueueForEntityWorkItems = separateEntityQueue;
            using AzureStorageOrchestrationService service = new(this.settings, this.migrationId);
            EntityBackendQueries entities = ((IEntityOrchestrationService)service).EntityBackendQueries!;
            if (hubAlreadyCreated)
            {
                await service.CreateIfNotExistsAsync();
            }

            // 2. Startup must check again even if the client already has credentials.
            await TestHelpers.BeginMigrationDrainAsync(this.settings, this.migrationId);
            await service.StartAsync();
            try
            {
                Assert.IsTrue(service.IsMigrationEnding);

                // 3. New receives must make the dispatchers back off.
                if (separateEntityQueue)
                {
                    IEntityOrchestrationService dispatcher = service;
                    await Assert.ThrowsExceptionAsync<OrchestrationServiceUnavailableException>(
                        () => dispatcher.LockNextOrchestrationWorkItemAsync(TimeSpan.Zero, default));
                    await Assert.ThrowsExceptionAsync<OrchestrationServiceUnavailableException>(
                        () => dispatcher.LockNextEntityWorkItemAsync(TimeSpan.Zero, default));
                }
                else
                {
                    await Assert.ThrowsExceptionAsync<OrchestrationServiceUnavailableException>(
                        () => service.LockNextTaskOrchestrationWorkItemAsync(TimeSpan.Zero, default));
                }

                OrchestrationServiceUnavailableException error = await Assert.ThrowsExceptionAsync<OrchestrationServiceUnavailableException>(
                    () => service.LockNextTaskActivityWorkItem(TimeSpan.Zero, default));
                Assert.AreEqual(10, service.GetDelayInSecondsAfterOnFetchException(error));

                // 4. Cached clients and worker callbacks must also stop.
                await Assert.ThrowsExceptionAsync<OrchestrationServiceUnavailableException>(() => service.CreateIfNotExistsAsync());
                await Assert.ThrowsExceptionAsync<OrchestrationServiceUnavailableException>(() => entities.GetEntityAsync(new EntityId("test", "key")));
                await Assert.ThrowsExceptionAsync<OrchestrationServiceUnavailableException>(() => service.GetOrchestrationHistoryAsync("instance", "execution"));
                await Assert.ThrowsExceptionAsync<OrchestrationServiceUnavailableException>(() => service.PurgeInstanceHistoryAsync("instance"));
                await Assert.ThrowsExceptionAsync<OrchestrationServiceUnavailableException>(() => service.RenewTaskActivityWorkItemLockAsync(new TaskActivityWorkItem()));
            }
            finally
            {
                await service.StopAsync();
            }
        }

        [TestMethod]
        public async Task Drain_WakesWorkersWaitingOnEmptyQueues()
        {
            // 1. Start both receives before the worker sees drain.
            using AzureStorageOrchestrationService service = new(this.settings, this.migrationId);
            await service.StartAsync();
            try
            {
                Task<TaskOrchestrationWorkItem> orchestration = service.LockNextTaskOrchestrationWorkItemAsync(TimeSpan.MaxValue, default);
                Task<TaskActivityWorkItem> activity = service.LockNextTaskActivityWorkItem(TimeSpan.MaxValue, default);
                Assert.IsFalse(orchestration.IsCompleted);
                Assert.IsFalse(activity.IsCompleted);

                // 2. Both waits should end without stopping the service.
                await TestHelpers.BeginMigrationDrainAsync(this.settings, this.migrationId);
                await TestHelpers.WaitFor(() => orchestration.IsCompleted && activity.IsCompleted, TimeSpan.FromSeconds(15));
                Assert.IsNull(await orchestration);
                Assert.IsNull(await activity);

                // 3. The next receive must back off.
                await Assert.ThrowsExceptionAsync<OrchestrationServiceUnavailableException>(
                    () => service.LockNextTaskOrchestrationWorkItemAsync(TimeSpan.Zero, default));
                await Assert.ThrowsExceptionAsync<OrchestrationServiceUnavailableException>(
                    () => service.LockNextTaskActivityWorkItem(TimeSpan.Zero, default));
            }
            finally
            {
                await service.StopAsync();
            }
        }

        [DataTestMethod]
        [DataRow(true)]
        [DataRow(false)]
        public async Task Drain_RetiresDispatchedActivityOnce(bool completeFirst)
        {
            this.settings.UseAppLease = false;
            TimeSpan timeout = TimeSpan.FromSeconds(15);
            using AzureStorageOrchestrationService worker = new(this.settings, this.migrationId);
            await worker.StartAsync();
            try
            {
                // 1. Start drain while an activity is running.
                await TestHelpers.EnqueueActivityAsync(worker, "in-flight");
                TaskActivityWorkItem item = await TestHelpers.LockActivityAsync(worker, timeout);
                Assert.IsNotNull(item);
                ConcurrentDictionary<string, ActivitySession> sessions =
                    TestHelpers.GetField<ConcurrentDictionary<string, ActivitySession>>(worker, "activeActivitySessions");
                AzureStorageOrchestrationServiceStats stats = TestHelpers.GetField<AzureStorageOrchestrationServiceStats>(worker, "stats");
                string popReceipt = sessions[item.Id].MessageData.OriginalQueueMessage.PopReceipt;
                Assert.AreEqual(1L, stats.ActiveActivityExecutions.Value);
                await TestHelpers.BeginMigrationDrainAsync(this.settings, this.migrationId);
                await TestHelpers.WaitFor(() => worker.IsMigrationEnding, timeout);

                // 2. The dispatcher also abandons an activity if completion fails.
                if (completeFirst)
                {
                    await Assert.ThrowsExceptionAsync<OrchestrationServiceUnavailableException>(
                        () => worker.CompleteTaskActivityWorkItemAsync(item, new TaskMessage()));
                    Assert.IsFalse(sessions.ContainsKey(item.Id));
                    Assert.AreEqual(0L, stats.ActiveActivityExecutions.Value);
                }

                await Assert.ThrowsExceptionAsync<OrchestrationServiceUnavailableException>(
                    () => worker.AbandonTaskActivityWorkItemAsync(item));
                Assert.IsFalse(sessions.ContainsKey(item.Id));
                Assert.AreEqual(0L, stats.ActiveActivityExecutions.Value);

                // 3. The original receipt still works only if the message was left alone.
                QueueClient queue = new(TestHelpers.GetTestStorageAccountConnectionString(), worker.WorkItemQueue.Name);
                await queue.DeleteMessageAsync(item.Id, popReceipt);
            }
            finally
            {
                await worker.StopAsync();
            }
        }

        [TestMethod]
        public async Task StopWorker_ClientStillObservesDrain()
        {
            // 1. The client can still use the service after the worker stops.
            using AzureStorageOrchestrationService service = new(this.settings, this.migrationId);
            await service.StartAsync();
            await service.StopAsync();
            await service.CreateIfNotExistsAsync();

            // 2. The refresh loop must still notice when migration ends.
            await TestHelpers.BeginMigrationDrainAsync(this.settings, this.migrationId);
            await TestHelpers.WaitFor(() => service.IsMigrationEnding, TimeSpan.FromSeconds(15));
            await Assert.ThrowsExceptionAsync<OrchestrationServiceUnavailableException>(() => service.GetOrchestrationStateAsync("instance", true));
        }
    }
}
