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
    using System.Linq;
    using System.Threading;
    using System.Threading.Tasks;
    using Azure.Data.Tables;
    using Azure.Storage.Queues;
    using Azure.Storage.Queues.Models;
    using DurableTask.AzureStorage.Messaging;
    using DurableTask.AzureStorage.Storage;
    using DurableTask.Core;
    using DurableTask.Core.Entities;
    using DurableTask.Core.Exceptions;
    using DurableTask.Core.History;
    using DurableTask.Test.Orchestrations;
    using Microsoft.VisualStudio.TestTools.UnitTesting;
    using Newtonsoft.Json.Linq;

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
            await TestHelpers.BreakAppLeaseAsync(this.settings.TaskHubName);
            await cleanup.DeleteAsync();
            StorageAccountClientProvider provider = this.settings.StorageAccountClientProvider!;
            TableClient control = provider.Table.CreateClient(provider.Table.CreateOptions()).GetTableClient(this.settings.TaskHubName + "MigrationCtrl");
            await control.DeleteAsync();

            for (int index = 0; index < this.settings.PartitionCount; index++)
            {
                await this.GetModifiedQueue(index).DeleteIfExistsAsync();
            }
        }

        [DataTestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task StartAsync_LeavesModifiedQueuesToCoordinator(bool migrating)
        {
            // 1. Leave one queue missing so we can detect any attempt to create it.
            this.settings.PartitionCount = 2;
            QueueClient first = this.GetModifiedQueue(0);
            await first.CreateAsync();
            await first.SendMessageAsync("existing");

            // 2. Starting a worker should leave both queues alone.
            using AzureStorageOrchestrationService service = migrating
                ? new AzureStorageOrchestrationService(this.settings, this.migrationId)
                : new AzureStorageOrchestrationService(this.settings);
            await service.StartAsync();
            try
            {
                Assert.AreEqual("existing", (await first.PeekMessageAsync()).Value.Body.ToString());
                Assert.IsFalse((await this.GetModifiedQueue(1).ExistsAsync()).Value);
            }
            finally
            {
                await service.StopAsync();
            }
        }

        [DataTestMethod]
        [DataRow(QueueClientMessageEncoding.UTF8)]
        [DataRow(QueueClientMessageEncoding.Base64)]
        public async Task ModifiedQueues_RouteNotificationsToTheControlPartition(QueueClientMessageEncoding encoding)
        {
            // 1. These IDs hash to control partitions 0 through 3, in order.
            string[] instanceIds = { "order-雪", "order-1", "order-0", "order-3" };
            this.settings.PartitionCount = instanceIds.Length;
            this.settings.QueueClientMessageEncoding = encoding;
            using AzureStorageOrchestrationService service = new(this.settings);
            MigratingAzureStorageClient client = new(this.settings, this.migrationId);
            try
            {
                // The coordinator creates the queues before it enables migration.
                for (int index = 0; index < instanceIds.Length; index++)
                {
                    await this.GetModifiedQueue(index).CreateAsync();
                }

                ModifiedInstancesQueue queues = new(client);
                for (int index = 0; index < instanceIds.Length; index++)
                {
                    await service.SendTaskOrchestrationMessageAsync(new TaskMessage
                    {
                        OrchestrationInstance = new OrchestrationInstance { InstanceId = instanceIds[index] },
                        Event = new EventRaisedEvent(-1, "input") { Name = "event" },
                    });
                    await queues.AddInstanceAsync(instanceIds[index], long.MaxValue - index);
                }

                // 2. Each control message and its notification must reach the same partition.
                using CancellationTokenSource timeout = new(TimeSpan.FromSeconds(30));
                ControlQueue[] controls = service.AllControlQueues.OrderBy(queue => queue.Name).ToArray();
                for (int index = 0; index < instanceIds.Length; index++)
                {
                    MessageData control = (await controls[index].GetMessagesAsync(timeout.Token)).Single();
                    Assert.AreEqual(instanceIds[index], control.TaskMessage.OrchestrationInstance.InstanceId);

                    PeekedMessage[] messages = (await this.GetModifiedQueue(index).PeekMessagesAsync(2)).Value;
                    Assert.AreEqual(1, messages.Length);
                    JObject body = JObject.Parse(messages[0].Body.ToString());
                    Assert.AreEqual(instanceIds[index], (string?)body["InstanceId"]);
                    Assert.AreEqual(long.MaxValue - index, (long?)body["SequenceNumber"]);
                }

                // 3. A cached queue must stop accepting writes when drain begins.
                await TestHelpers.BeginMigrationDrainAsync(this.settings, this.migrationId);
                await client.InitializeMigrationAsync(refresh: true);
                await Assert.ThrowsExceptionAsync<OrchestrationServiceUnavailableException>(
                    () => queues.AddInstanceAsync(instanceIds[0], 1));
            }
            finally
            {
                await client.StopMigrationTokenRefreshAsync();
            }
        }

        [TestMethod]
        public async Task CreateDuringMigration_NotifiesOnceWhenDuplicateIsSkipped()
        {
            // 1. Create an instance and skip a second start while it is pending.
            QueueClient queue = this.GetModifiedQueue(0);
            await queue.CreateAsync();
            using AzureStorageOrchestrationService service = new(this.settings, this.migrationId);
            TaskHubClient client = new(service);
            OrchestrationInstance created = await client.CreateOrchestrationInstanceAsync("Example", "", "target", null);
            await client.CreateOrchestrationInstanceAsync(
                "Example",
                "",
                created.InstanceId,
                input: null,
                tags: null,
                dedupeStatuses: new[] { OrchestrationStatus.Pending });

            // 2. The row and the only notification describe the first start.
            TableEntity row = (await this.GetInstanceTable().GetEntityAsync<TableEntity>(created.InstanceId, "")).Value;
            Assert.AreEqual(created.ExecutionId, row.GetString("ExecutionId"));
            Assert.AreEqual(nameof(OrchestrationStatus.Pending), row.GetString("RuntimeStatus"));
            Assert.AreEqual(this.migrationId, row.GetGuid("MigrationId"));
            Assert.AreEqual(1L, row.GetInt64("SequenceNumber"));
            await AssertNotificationAsync(queue, created.InstanceId, 1);
        }

        [DataTestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task CreateDuringMigration_ScheduledStartHasNoHistory(bool hasPriorMigration)
        {
            // 1. An earlier migration may have left only its ID and sequence.
            QueueClient queue = this.GetModifiedQueue(0);
            await queue.CreateAsync();
            using AzureStorageOrchestrationService service = new(this.settings, this.migrationId);
            await service.CreateIfNotExistsAsync();
            TableClient instances = this.GetInstanceTable();
            if (hasPriorMigration)
            {
                await instances.AddEntityAsync(new TableEntity("target", "")
                {
                    ["MigrationId"] = Guid.NewGuid(),
                    ["SequenceNumber"] = 41L,
                });
            }

            // 2. Schedule the first execution for tomorrow.
            TaskHubClient client = new(service);
            DateTime startAt = DateTime.UtcNow.Date.AddDays(1);
            OrchestrationInstance created = await client.CreateScheduledOrchestrationInstanceAsync(
                "Example",
                "",
                "target",
                input: null,
                startAt: startAt);

            // 3. Creation writes the pending row and one notification before any history exists.
            TableEntity row = (await instances.GetEntityAsync<TableEntity>(created.InstanceId, "")).Value;
            Assert.AreEqual(created.ExecutionId, row.GetString("ExecutionId"));
            Assert.AreEqual(nameof(OrchestrationStatus.Pending), row.GetString("RuntimeStatus"));
            Assert.AreEqual(startAt, row.GetDateTimeOffset("ScheduledStartTime")?.UtcDateTime);
            Assert.AreEqual(this.migrationId, row.GetGuid("MigrationId"));
            Assert.AreEqual(1L, row.GetInt64("SequenceNumber"));
            Assert.IsFalse(await this.GetHistoryTable().QueryAsync<TableEntity>(e => e.PartitionKey == created.InstanceId).AnyAsync());
            await AssertNotificationAsync(queue, created.InstanceId, 1);
        }

        [DataTestMethod]
        [DataRow(true, 42L)]
        [DataRow(false, 1L)]
        public async Task RecreateDuringMigration_UsesOnlyTheCurrentSequence(bool sameMigration, long expectedSequence)
        {
            // 1. The last execution finished at sequence 41.
            QueueClient queue = this.GetModifiedQueue(0);
            await queue.CreateAsync();
            using AzureStorageOrchestrationService service = new(this.settings, this.migrationId);
            await service.CreateIfNotExistsAsync();
            TableClient instances = this.GetInstanceTable();
            Guid previousMigrationId = sameMigration ? this.migrationId : Guid.NewGuid();
            await instances.AddEntityAsync(new TableEntity("target", "")
            {
                ["ExecutionId"] = "old",
                ["Name"] = "Example",
                ["RuntimeStatus"] = nameof(OrchestrationStatus.Completed),
                ["CreatedTime"] = DateTime.UtcNow,
                ["LastUpdatedTime"] = DateTime.UtcNow,
                ["MigrationId"] = previousMigrationId,
                ["SequenceNumber"] = 41L,
            });
            TableClient history = this.GetHistoryTable();
            await history.AddEntityAsync(new TableEntity("target", "sentinel")
            {
                ["ExecutionId"] = "old",
                ["MigrationId"] = previousMigrationId,
                ["SequenceNumber"] = 41L,
            });
            TableEntity original = (await history.GetEntityAsync<TableEntity>("target", "sentinel")).Value;

            // 2. Reusing the ID only advances the sequence within the same migration.
            TaskHubClient client = new(service);
            OrchestrationInstance created = await client.CreateOrchestrationInstanceAsync("Example", "", "target", null);
            TableEntity row = (await instances.GetEntityAsync<TableEntity>(created.InstanceId, "")).Value;
            Assert.AreEqual(created.ExecutionId, row.GetString("ExecutionId"));
            Assert.AreEqual(this.migrationId, row.GetGuid("MigrationId"));
            Assert.AreEqual(expectedSequence, row.GetInt64("SequenceNumber"));
            await AssertNotificationAsync(queue, created.InstanceId, expectedSequence);

            // 3. The previous execution's history stays untouched until the first checkpoint.
            TableEntity sentinel = (await history.GetEntityAsync<TableEntity>(created.InstanceId, "sentinel")).Value;
            Assert.AreEqual(original.ETag, sentinel.ETag);
            Assert.AreEqual("old", sentinel.GetString("ExecutionId"));
            Assert.AreEqual(previousMigrationId, sentinel.GetGuid("MigrationId"));
            Assert.AreEqual(41L, sentinel.GetInt64("SequenceNumber"));
        }

        [TestMethod]
        public async Task CreateDuringMigration_FailedNotificationPreventsInstanceWrite()
        {
            // 1. Leave the notification queue missing.
            using AzureStorageOrchestrationService service = new(this.settings, this.migrationId);
            TaskHubClient client = new(service);
            DurableTaskStorageException error = await Assert.ThrowsExceptionAsync<DurableTaskStorageException>(
                () => client.CreateOrchestrationInstanceAsync("Example", "", "target", null));

            // 2. The instance row must not be written if the notification fails.
            Assert.AreEqual(404, error.HttpStatusCode);
            Assert.IsFalse((await this.GetInstanceTable().GetEntityIfExistsAsync<TableEntity>("target", "")).HasValue);
        }

        [TestMethod]
        public async Task RecreateDuringMigration_StaleETagStillEnqueuesNotification()
        {
            // 1. Another writer changes the row after we read its ETag.
            QueueClient queue = this.GetModifiedQueue(0);
            await queue.CreateAsync();
            using AzureStorageOrchestrationService service = new(this.settings, this.migrationId);
            await service.CreateIfNotExistsAsync();
            TableClient instances = this.GetInstanceTable();
            await instances.AddEntityAsync(new TableEntity("target", "")
            {
                ["ExecutionId"] = "old",
                ["MigrationId"] = this.migrationId,
                ["SequenceNumber"] = 41L,
            });
            TableEntity original = (await instances.GetEntityAsync<TableEntity>("target", "")).Value;
            await instances.UpdateEntityAsync(new TableEntity("target", "") { ["ExecutionId"] = "winner" }, original.ETag);

            // 2. Try to replace the row with the old ETag.
            ExecutionStartedEvent start = new(-1, "input")
            {
                Name = "Example",
                OrchestrationInstance = new OrchestrationInstance { InstanceId = "target", ExecutionId = "loser" },
            };
            bool written = await service.TrackingStore.SetNewExecutionAsync(
                start,
                original.ETag,
                inputPayloadOverride: null,
                sequenceNumber: 41);

            // 3. The write failed, but the notification was already queued.
            Assert.IsFalse(written);
            TableEntity row = (await instances.GetEntityAsync<TableEntity>("target", "")).Value;
            Assert.AreEqual("winner", row.GetString("ExecutionId"));
            Assert.AreEqual(41L, row.GetInt64("SequenceNumber"));
            await AssertNotificationAsync(queue, "target", 42);
        }

        [TestMethod]
        public async Task CreateWithoutMigration_WritesNoMigrationColumns()
        {
            // 1. A normal client can create an instance without a notification queue.
            using AzureStorageOrchestrationService service = new(this.settings);
            TaskHubClient client = new(service);
            OrchestrationInstance created = await client.CreateOrchestrationInstanceAsync("Example", "", "target", null);

            // 2. The row contains no migration metadata.
            TableEntity row = (await this.GetInstanceTable().GetEntityAsync<TableEntity>(created.InstanceId, "")).Value;
            Assert.IsFalse(row.ContainsKey("MigrationId"));
            Assert.IsFalse(row.ContainsKey("SequenceNumber"));
            Assert.IsFalse((await this.GetModifiedQueue(0).ExistsAsync()).Value);
        }

        [DataTestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task CheckpointDuringMigration_NotifiesOncePerEpisode(bool hasPriorMigration)
        {
            // 1. An earlier migration may have stopped between the history and instance writes.
            this.settings.MaxQueuePollingInterval = TimeSpan.FromMilliseconds(100);
            QueueClient queue = this.GetModifiedQueue(0);
            await queue.CreateAsync();
            using AzureStorageOrchestrationService service = new(this.settings, this.migrationId);
            await service.CreateIfNotExistsAsync();
            if (hasPriorMigration)
            {
                await this.SeedPriorMigrationAsync(includeHistory: true);
            }

            // 2. Run two activities in sequence and let the worker save each turn.
            TaskHubClient client = new(service);
            OrchestrationInstance target = await client.CreateOrchestrationInstanceAsync(
                typeof(SimplestGreetingsOrchestration),
                "target",
                input: null);
            using TaskHubWorker worker = new(service);
            worker.AddTaskOrchestrations(typeof(SimplestGreetingsOrchestration));
            worker.AddTaskActivities(typeof(SimplestGetUserTask), typeof(SimplestSendGreetingTask));
            await worker.StartAsync();
            try
            {
                OrchestrationState result = await client.WaitForOrchestrationAsync(target, TimeSpan.FromSeconds(60));
                Assert.AreEqual(OrchestrationStatus.Completed, result?.OrchestrationStatus);
            }
            finally
            {
                await worker.StopAsync();
            }

            // 3. Count the saved turns independently of the migration notifications.
            TableClient history = this.GetHistoryTable();
            string filter = TableClient.CreateQueryFilter(
                $"PartitionKey eq {target.InstanceId} and EventType eq {nameof(EventType.OrchestratorStarted)}");
            int episodes = await history.QueryAsync<TableEntity>(filter).CountAsync();
            Assert.IsTrue(episodes >= 3);
            int expected = 1 + episodes;
            TableEntity instance = (await this.GetInstanceTable().GetEntityAsync<TableEntity>(target.InstanceId, "")).Value;
            TableEntity sentinel = (await history.GetEntityAsync<TableEntity>(target.InstanceId, "sentinel")).Value;
            foreach (TableEntity row in new[] { instance, sentinel })
            {
                Assert.AreEqual(this.migrationId, row.GetGuid("MigrationId"));
                Assert.AreEqual((long)expected, row.GetInt64("SequenceNumber"));
            }

            // 4. Creation and each checkpoint must have exactly one notification.
            PeekedMessage[] messages = (await queue.PeekMessagesAsync(32)).Value;
            JObject[] notifications = messages.Select(message => JObject.Parse(message.Body.ToString())).ToArray();
            Assert.AreEqual(expected, notifications.Length);
            Assert.IsTrue(notifications.All(notification => (string?)notification["InstanceId"] == target.InstanceId));
            CollectionAssert.AreEquivalent(
                Enumerable.Range(1, expected).Select(sequence => (long)sequence).ToArray(),
                notifications.Select(notification => (long)notification["SequenceNumber"]!).ToArray());
        }

        [DataTestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task CheckpointWithoutMigration_InstanceETagsDoNotWriteMigrationMetadata(bool hasPriorMigration)
        {
            // 1. Enable instance ETags without starting a migration.
            this.settings.UseInstanceTableEtag = true;
            using AzureStorageOrchestrationService service = new(this.settings);
            await service.StartAsync();
            try
            {
                if (hasPriorMigration)
                {
                    await this.SeedPriorMigrationAsync(includeHistory: false);
                }

                // 2. Create the instance and save its first checkpoint.
                await SaveLargeCheckpointAsync(service);

                // 3. Neither row should carry migration metadata.
                TableEntity instance = (await this.GetInstanceTable().GetEntityAsync<TableEntity>("target", "")).Value;
                TableEntity sentinel = (await this.GetHistoryTable().GetEntityAsync<TableEntity>("target", "sentinel")).Value;
                Assert.IsTrue(sentinel.GetBoolean("IsCheckpointComplete") == true);
                foreach (TableEntity row in new[] { instance, sentinel })
                {
                    Assert.IsFalse(row.ContainsKey("MigrationId"));
                    Assert.IsFalse(row.ContainsKey("SequenceNumber"));
                }

                Assert.IsFalse((await this.GetModifiedQueue(0).ExistsAsync()).Value);
            }
            finally
            {
                await service.StopAsync();
            }
        }

        [TestMethod]
        public async Task CheckpointDuringMigration_WritesOneSequenceAcrossHistoryBatches()
        {
            // 1. Give the worker a queue for migration notifications.
            QueueClient queue = this.GetModifiedQueue(0);
            await queue.CreateAsync();
            using AzureStorageOrchestrationService service = new(this.settings, this.migrationId);
            await service.StartAsync();
            try
            {
                // 2. Save more events than fit in one table transaction.
                await SaveLargeCheckpointAsync(service, queue);

                // 3. Both tables and the single notification describe the same checkpoint.
                TableEntity instance = (await this.GetInstanceTable().GetEntityAsync<TableEntity>("target", "")).Value;
                TableEntity sentinel = (await this.GetHistoryTable().GetEntityAsync<TableEntity>("target", "sentinel")).Value;
                Assert.IsTrue(sentinel.GetBoolean("IsCheckpointComplete") == true);
                foreach (TableEntity row in new[] { instance, sentinel })
                {
                    Assert.AreEqual(this.migrationId, row.GetGuid("MigrationId"));
                    Assert.AreEqual(2L, row.GetInt64("SequenceNumber"));
                }

                await AssertNotificationAsync(queue, "target", 2);
            }
            finally
            {
                await service.StopAsync();
            }
        }

        [DataTestMethod]
        [DataRow(false, 2L)]
        [DataRow(true, 2L)]
        [DataRow(false, 3L)]
        [DataRow(true, 3L)]
        public async Task CheckpointDuringMigration_ResumesFromHistoryAfterInstanceWriteFails(
            bool completed,
            long historySequence)
        {
            // 1. Migration must check the instance ETag even when the setting is off.
            this.settings.UseInstanceTableEtag = false;
            this.settings.MaxQueuePollingInterval = TimeSpan.FromMilliseconds(100);
            QueueClient queue = this.GetModifiedQueue(0);
            await queue.CreateAsync();
            using AzureStorageOrchestrationService service = new(this.settings, this.migrationId);
            await service.StartAsync();
            try
            {
                TaskHubClient client = new(service);
                OrchestrationInstance target = await client.CreateOrchestrationInstanceAsync("Example", "", "target", null);
                using CancellationTokenSource timeout = new(TimeSpan.FromSeconds(30));
                await queue.ClearMessagesAsync();

                // 2. Change the ETag after each read so history advances while the instance stays at 1.
                TableClient instances = this.GetInstanceTable();
                TableClient history = this.GetHistoryTable();
                TableEntity? saved = null;
                for (long sequence = 2; sequence <= historySequence; sequence++)
                {
                    TaskOrchestrationWorkItem item = sequence == 2
                        ? await LockStartAsync(service, timeout.Token)
                        : await LockNextEventAsync();
                    TableEntity pending = (await instances.GetEntityAsync<TableEntity>("target", "")).Value;
                    await instances.UpdateEntityAsync(
                        new TableEntity("target", "") { ["CustomStatus"] = $"changed-{sequence}" },
                        pending.ETag);
                    if (completed && sequence == historySequence)
                    {
                        item.OrchestrationRuntimeState.AddEvent(new ExecutionCompletedEvent(-1, "done", OrchestrationStatus.Completed));
                    }

                    SessionAbortedException error = await Assert.ThrowsExceptionAsync<SessionAbortedException>(() => CommitAsync(service, item));
                    Assert.IsInstanceOfType(error.InnerException, typeof(DurableTaskStorageException));
                    Assert.AreEqual(412, ((DurableTaskStorageException)error.InnerException!).HttpStatusCode);
                    saved = (await history.GetEntityAsync<TableEntity>("target", "sentinel")).Value;
                    Assert.AreEqual(sequence, saved.GetInt64("SequenceNumber"));
                    Assert.AreEqual(1L, (await instances.GetEntityAsync<TableEntity>("target", "")).Value.GetInt64("SequenceNumber"));
                    await AssertNotificationAsync(queue, "target", sequence);
                    await queue.ClearMessagesAsync();
                }

                // 3. Repair a completed instance or save the next event on a running instance.
                Assert.IsNotNull(saved);
                if (completed)
                {
                    await client.RaiseEventAsync(target, "next", "input");
                    Assert.IsNull(await service.LockNextTaskOrchestrationWorkItemAsync(TimeSpan.MaxValue, timeout.Token));
                }
                else
                {
                    TaskOrchestrationWorkItem next = await LockNextEventAsync();
                    next.OrchestrationRuntimeState.AddEvent(new ExecutionCompletedEvent(-1, "done", OrchestrationStatus.Completed));
                    await CommitAsync(service, next);
                }

                // 4. Only new work advances the history sequence.
                long expectedSequence = completed ? historySequence : historySequence + 1;
                TableEntity row = (await instances.GetEntityAsync<TableEntity>("target", "")).Value;
                TableEntity sentinel = (await history.GetEntityAsync<TableEntity>("target", "sentinel")).Value;
                Assert.AreEqual(nameof(OrchestrationStatus.Completed), row.GetString("RuntimeStatus"));
                Assert.AreEqual(this.migrationId, row.GetGuid("MigrationId"));
                Assert.AreEqual(this.migrationId, sentinel.GetGuid("MigrationId"));
                Assert.AreEqual(expectedSequence, row.GetInt64("SequenceNumber"));
                Assert.AreEqual(expectedSequence, sentinel.GetInt64("SequenceNumber"));
                Assert.AreEqual(completed, saved.ETag == sentinel.ETag, "Recovery must leave the completed history unchanged.");
                await AssertNotificationAsync(queue, "target", expectedSequence);

                async Task<TaskOrchestrationWorkItem> LockNextEventAsync()
                {
                    await client.RaiseEventAsync(target, "next", "input");
                    TaskOrchestrationWorkItem item = await service.LockNextTaskOrchestrationWorkItemAsync(TimeSpan.MaxValue, timeout.Token);
                    Assert.IsNotNull(item);
                    HistoryEvent raised = item.NewMessages.Single().Event;
                    Assert.IsInstanceOfType(raised, typeof(EventRaisedEvent));
                    item.OrchestrationRuntimeState.AddEvent(new OrchestratorStartedEvent(-1));
                    item.OrchestrationRuntimeState.AddEvent(raised);
                    return item;
                }
            }
            finally
            {
                await service.StopAsync();
            }
        }

        [DataTestMethod]
        [DataRow(false, false)]
        [DataRow(false, true)]
        [DataRow(true, false)]
        [DataRow(true, true)]
        public async Task TerminalRecovery_ReplaysOnlyOutsideMigrationWhenEnabled(
            bool migrating,
            bool missingInstance)
        {
            // 1. Complete an orchestration with terminal replay enabled.
            this.settings.AllowReplayingTerminalInstances = true;
            this.settings.UseInstanceTableEtag = false;
            this.settings.MaxQueuePollingInterval = TimeSpan.FromMilliseconds(100);
            QueueClient queue = this.GetModifiedQueue(0);
            if (migrating)
            {
                await queue.CreateAsync();
            }

            using AzureStorageOrchestrationService service = migrating
                ? new(this.settings, this.migrationId)
                : new(this.settings);
            await service.StartAsync();
            try
            {
                using CancellationTokenSource timeout = new(TimeSpan.FromSeconds(30));
                OrchestrationInstance target = await this.SaveCompletedHistoryAsync(service, missingInstance, timeout.Token);
                if (migrating)
                {
                    await queue.ClearMessagesAsync();
                }

                // 2. A late event repairs the row in both modes. Only ordinary workers replay it.
                TaskHubClient client = new(service);
                await client.RaiseEventAsync(target, "late", "input");
                TaskOrchestrationWorkItem replay = await service.LockNextTaskOrchestrationWorkItemAsync(TimeSpan.MaxValue, timeout.Token);
                if (replay != null)
                {
                    await service.ReleaseTaskOrchestrationWorkItemAsync(replay);
                }

                TableEntity repaired = (await this.GetInstanceTable().GetEntityAsync<TableEntity>("target", "")).Value;
                Assert.AreEqual(target.ExecutionId, repaired.GetString("ExecutionId"));
                Assert.AreEqual(nameof(OrchestrationStatus.Completed), repaired.GetString("RuntimeStatus"));
                Assert.AreEqual(!migrating, replay != null, "Migration must skip terminal replay even when enabled.");
                if (migrating)
                {
                    Assert.AreEqual(2L, repaired.GetInt64("SequenceNumber"));
                    await AssertNotificationAsync(queue, "target", 2);
                }
            }
            finally
            {
                await service.StopAsync();
            }
        }

        [DataTestMethod]
        [DataRow(false, false)]
        [DataRow(false, true)]
        [DataRow(true, false)]
        [DataRow(true, true)]
        public async Task TerminalRecovery_StartsAtOneWhenHistoryPredatesMigration(
            bool hasPriorMigration,
            bool missingInstance)
        {
            // 1. Save completed history before this migration starts.
            this.settings.MaxQueuePollingInterval = TimeSpan.FromMilliseconds(100);
            QueueClient queue = this.GetModifiedQueue(0);
            await queue.CreateAsync();
            Guid? previousId = hasPriorMigration ? Guid.NewGuid() : null;
            if (previousId.HasValue)
            {
                await TestHelpers.CreateMigrationControlAsync(this.settings, previousId.Value);
            }

            OrchestrationInstance target;
            using (AzureStorageOrchestrationService previous = previousId.HasValue
                ? new(this.settings, previousId.Value)
                : new(this.settings))
            {
                await previous.StartAsync();
                try
                {
                    using CancellationTokenSource timeout = new(TimeSpan.FromSeconds(30));
                    target = await this.SaveCompletedHistoryAsync(previous, missingInstance, timeout.Token);
                }
                finally
                {
                    await previous.StopAsync();
                }
            }

            // 2. The old history has no sequence or belongs to a different migration.
            TableClient history = this.GetHistoryTable();
            TableEntity[] before = await history.QueryAsync<TableEntity>(row => row.PartitionKey == target.InstanceId).ToArrayAsync();
            TableEntity sentinel = before.Single(row => row.RowKey == "sentinel");
            Assert.AreEqual(previousId, sentinel.GetGuid("MigrationId"));
            Assert.AreEqual(hasPriorMigration ? 2L : (long?)null, sentinel.GetInt64("SequenceNumber"));
            await queue.ClearMessagesAsync();

            // 3. A late event lets the new worker repair the stale or missing instance.
            using AzureStorageOrchestrationService service = new(this.settings, this.migrationId);
            await service.StartAsync();
            try
            {
                using CancellationTokenSource timeout = new(TimeSpan.FromSeconds(30));
                TaskHubClient client = new(service);
                await client.RaiseEventAsync(target, "late", "input");
                Assert.IsNull(await service.LockNextTaskOrchestrationWorkItemAsync(TimeSpan.MaxValue, timeout.Token));

                // 4. Only the instance and its notification get the new sequence.
                TableEntity repaired = (await this.GetInstanceTable().GetEntityAsync<TableEntity>(target.InstanceId, "")).Value;
                Assert.AreEqual(target.ExecutionId, repaired.GetString("ExecutionId"));
                Assert.AreEqual(nameof(OrchestrationStatus.Completed), repaired.GetString("RuntimeStatus"));
                Assert.AreEqual(this.migrationId, repaired.GetGuid("MigrationId"));
                Assert.AreEqual(1L, repaired.GetInt64("SequenceNumber"));
                await AssertNotificationAsync(queue, target.InstanceId, 1);

                TableEntity[] after = await history.QueryAsync<TableEntity>(row => row.PartitionKey == target.InstanceId).ToArrayAsync();
                CollectionAssert.AreEquivalent(
                    before.Select(row => (row.RowKey, row.ETag)).ToArray(),
                    after.Select(row => (row.RowKey, row.ETag)).ToArray());
            }
            finally
            {
                await service.StopAsync();
            }
        }

        [TestMethod]
        public async Task CheckpointDuringMigration_FailedNotificationPreventsHistoryWrite()
        {
            // 1. Remove the queue after creation so the checkpoint cannot notify migration.
            QueueClient queue = this.GetModifiedQueue(0);
            await queue.CreateAsync();
            using AzureStorageOrchestrationService service = new(this.settings, this.migrationId);
            await service.StartAsync();
            try
            {
                TaskHubClient client = new(service);
                await client.CreateOrchestrationInstanceAsync("Example", "", "target", null);
                using CancellationTokenSource timeout = new(TimeSpan.FromSeconds(30));
                TaskOrchestrationWorkItem item = await LockStartAsync(service, timeout.Token);
                await queue.DeleteAsync();

                // 2. The failed notification leaves the pending row and empty history intact.
                DurableTaskStorageException error = await Assert.ThrowsExceptionAsync<DurableTaskStorageException>(() => CommitAsync(service, item));
                Assert.AreEqual(404, error.HttpStatusCode);
                TableEntity row = (await this.GetInstanceTable().GetEntityAsync<TableEntity>("target", "")).Value;
                Assert.AreEqual(nameof(OrchestrationStatus.Pending), row.GetString("RuntimeStatus"));
                Assert.AreEqual(1L, row.GetInt64("SequenceNumber"));
                Assert.IsFalse((await this.GetHistoryTable().GetEntityIfExistsAsync<TableEntity>("target", "sentinel")).HasValue);
            }
            finally
            {
                await service.StopAsync();
            }
        }

        async Task<OrchestrationInstance> SaveCompletedHistoryAsync(
            AzureStorageOrchestrationService service,
            bool missingInstance,
            CancellationToken cancellationToken)
        {
            TaskHubClient client = new(service);
            OrchestrationInstance target = await client.CreateOrchestrationInstanceAsync("Example", "", "target", null);
            TableClient instances = this.GetInstanceTable();
            TableEntity pending = (await instances.GetEntityAsync<TableEntity>("target", "")).Value;
            TaskOrchestrationWorkItem item = await LockStartAsync(service, cancellationToken);
            item.OrchestrationRuntimeState.AddEvent(new ExecutionCompletedEvent(-1, "done", OrchestrationStatus.Completed));
            await CommitAsync(service, item);

            // Simulate a crash after saving history but before updating the instance.
            if (missingInstance)
            {
                await instances.DeleteEntityAsync("target", "");
            }
            else
            {
                await instances.UpsertEntityAsync(pending, TableUpdateMode.Replace);
            }

            return target;
        }

        async Task SeedPriorMigrationAsync(bool includeHistory)
        {
            Guid previousId = Guid.NewGuid();
            await this.GetInstanceTable().AddEntityAsync(new TableEntity("target", "")
            {
                ["MigrationId"] = previousId,
                ["SequenceNumber"] = 1000L,
            });
            if (includeHistory)
            {
                await this.GetHistoryTable().AddEntityAsync(new TableEntity("target", "sentinel")
                {
                    ["MigrationId"] = previousId,
                    ["SequenceNumber"] = 1001L,
                });
            }
        }

        static async Task SaveLargeCheckpointAsync(
            AzureStorageOrchestrationService service,
            QueueClient? queue = null)
        {
            TaskHubClient client = new(service);
            await client.CreateOrchestrationInstanceAsync("Example", "", "target", null);
            if (queue != null)
            {
                await AssertNotificationAsync(queue, "target", 1);
                await queue.ClearMessagesAsync();
            }

            using CancellationTokenSource timeout = new(TimeSpan.FromSeconds(30));
            TaskOrchestrationWorkItem item = await LockStartAsync(service, timeout.Token);
            for (int i = 0; i < 100; i++)
            {
                item.OrchestrationRuntimeState.AddEvent(new EventRaisedEvent(-1, "input") { Name = "signal" });
            }

            await CommitAsync(service, item);
        }

        static async Task<TaskOrchestrationWorkItem> LockStartAsync(
            AzureStorageOrchestrationService service,
            CancellationToken cancellationToken)
        {
            TaskOrchestrationWorkItem item = await service.LockNextTaskOrchestrationWorkItemAsync(TimeSpan.MaxValue, cancellationToken);
            Assert.IsNotNull(item);
            HistoryEvent start = item.NewMessages.Single().Event;
            Assert.IsInstanceOfType(start, typeof(ExecutionStartedEvent));
            item.OrchestrationRuntimeState.AddEvent(new OrchestratorStartedEvent(-1));
            item.OrchestrationRuntimeState.AddEvent(start);
            return item;
        }

        static async Task CommitAsync(
            AzureStorageOrchestrationService service,
            TaskOrchestrationWorkItem item)
        {
            item.OrchestrationRuntimeState.AddEvent(new OrchestratorCompletedEvent(-1));
            try
            {
                await service.CompleteTaskOrchestrationWorkItemAsync(
                    item,
                    item.OrchestrationRuntimeState,
                    Array.Empty<TaskMessage>(),
                    Array.Empty<TaskMessage>(),
                    Array.Empty<TaskMessage>(),
                    null,
                    null);
            }
            finally
            {
                await service.ReleaseTaskOrchestrationWorkItemAsync(item);
            }
        }

        TableClient GetInstanceTable() => new(TestHelpers.GetTestStorageAccountConnectionString(), this.settings.InstanceTableName);

        TableClient GetHistoryTable() => new(TestHelpers.GetTestStorageAccountConnectionString(), this.settings.HistoryTableName);

        static async Task AssertNotificationAsync(QueueClient queue, string instanceId, long sequenceNumber)
        {
            PeekedMessage[] messages = (await queue.PeekMessagesAsync(2)).Value;
            Assert.AreEqual(1, messages.Length);
            JObject body = JObject.Parse(messages[0].Body.ToString());
            Assert.AreEqual(instanceId, (string?)body["InstanceId"]);
            Assert.AreEqual(sequenceNumber, (long?)body["SequenceNumber"]);
        }

        QueueClient GetModifiedQueue(int index)
        {
            QueueClientOptions options = new()
            {
                MessageEncoding = this.settings.QueueClientMessageEncoding == QueueClientMessageEncoding.Base64
                    ? QueueMessageEncoding.Base64
                    : QueueMessageEncoding.None,
            };
            return new QueueClient(
                TestHelpers.GetTestStorageAccountConnectionString(),
                $"{this.settings.TaskHubName.ToLowerInvariant()}-modified-{index:00}",
                options);
        }

        [DataTestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task ControlQueueVisibility_MigrationCapsReceivesRenewalsAndAbandons(bool migrating)
        {
            // 1. Create the queues without starting any listeners.
            TimeSpan configured = TimeSpan.FromMinutes(2);
            this.settings.ControlQueueVisibilityTimeout = configured;
            this.settings.WorkItemQueueVisibilityTimeout = configured;
            using AzureStorageOrchestrationService service = migrating
                ? new AzureStorageOrchestrationService(this.settings, this.migrationId)
                : new AzureStorageOrchestrationService(this.settings);
            await service.CreateIfNotExistsAsync();
            ControlQueue control = service.AllControlQueues.Single();
            WorkItemQueue activity = service.WorkItemQueue;
            using CancellationTokenSource timeout = new(TimeSpan.FromSeconds(30));
            TaskMessage taskMessage = new()
            {
                OrchestrationInstance = new OrchestrationInstance { InstanceId = "target", ExecutionId = "execution" },
                Event = new EventRaisedEvent(-1, "input") { Name = "event" },
            };
            await control.AddMessageAsync(taskMessage, taskMessage.OrchestrationInstance);
            await activity.AddMessageAsync(taskMessage, taskMessage.OrchestrationInstance);

            // 2. Check the deadlines returned by Storage on receive and renewal.
            TimeSpan expected = migrating ? TimeSpan.FromSeconds(30) : configured;
            DateTimeOffset before = DateTimeOffset.UtcNow;
            MessageData message = (await control.GetMessagesAsync(timeout.Token)).Single();
            AssertVisibility(message.OriginalQueueMessage.NextVisibleOn!.Value, before, expected);
            before = DateTimeOffset.UtcNow;
            await control.RenewMessageAsync(message, session: null!);
            AssertVisibility(message.OriginalQueueMessage.NextVisibleOn!.Value, before, expected);

            // 3. Both abandon paths must cap long delays and keep shorter ones.
            foreach ((long count, int seconds) in new[] { (1L, 2), (5L, 32), (10L, 600), (long.MaxValue, 600) })
            {
                SetDequeueCount(message, count);
                TimeSpan delay = TimeSpan.FromSeconds(migrating ? Math.Min(30, seconds) : seconds);
                before = DateTimeOffset.UtcNow;
                await control.AbandonMessageAsync(message, "Testing control message backoff.");
                AssertVisibility(message.OriginalQueueMessage.NextVisibleOn!.Value, before, delay);

                // A message that fails to deserialize is abandoned using the raw receipt.
                before = DateTimeOffset.UtcNow;
                UpdateReceipt? receipt = await control.AbandonMessageAsync(
                    message.OriginalQueueMessage,
                    "Testing raw control message backoff.");
                Assert.IsNotNull(receipt);
                AssertVisibility(receipt.NextVisibleOn, before, delay);
                message.Update(receipt);
            }

            // 4. Activity messages and the caller's settings keep their original timeouts.
            before = DateTimeOffset.UtcNow;
            MessageData work = await activity.GetMessageAsync(timeout.Token);
            AssertVisibility(work.OriginalQueueMessage.NextVisibleOn!.Value, before, configured);
            SetDequeueCount(work, 10);
            before = DateTimeOffset.UtcNow;
            await activity.AbandonMessageAsync(work, "Testing activity backoff.");
            AssertVisibility(work.OriginalQueueMessage.NextVisibleOn!.Value, before, TimeSpan.FromMinutes(10));
            Assert.AreEqual(configured, this.settings.ControlQueueVisibilityTimeout);

            static void SetDequeueCount(MessageData message, long count)
            {
                QueueMessage original = message.OriginalQueueMessage;
                message.OriginalQueueMessage = QueuesModelFactory.QueueMessage(
                    original.MessageId,
                    original.PopReceipt,
                    original.Body,
                    count);
            }

            static void AssertVisibility(DateTimeOffset nextVisible, DateTimeOffset before, TimeSpan expected)
            {
                // Storage timestamps have second precision.
                Assert.IsTrue(nextVisible >= before.Add(expected).AddSeconds(-1), $"Visibility {nextVisible:O} was too short for {expected}.");
                Assert.IsTrue(nextVisible <= DateTimeOffset.UtcNow.Add(expected), $"Visibility {nextVisible:O} exceeded {expected}.");
            }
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
                Assert.IsFalse((await this.GetModifiedQueue(0).ExistsAsync()).Value);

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

        [TestMethod]
        public async Task Drain_ExtendedSessionDoesNotDispatchBufferedEntitySignal()
        {
            // 1. Open an extended session with the first signal.
            this.settings.ExtendedSessionsEnabled = true;
            this.settings.UseSeparateQueueForEntityWorkItems = true;
            this.settings.MaxQueuePollingInterval = TimeSpan.FromMilliseconds(100);
            using AzureStorageOrchestrationService service = new(this.settings, this.migrationId);
            OrchestrationInstance entity = new() { InstanceId = "@counter@one" };
            TaskMessage Signal() => ClientEntityHelpers.EmitOperationSignal(
                entity,
                Guid.NewGuid(),
                "increment",
                input: null,
                scheduledTimeUtc: null).AsTaskMessage();

            await service.StartAsync();
            try
            {
                await service.SendTaskOrchestrationMessageAsync(Signal());
                IEntityOrchestrationService dispatcher = service;
                using CancellationTokenSource timeout = new(TimeSpan.FromSeconds(15));
                TaskOrchestrationWorkItem item = await dispatcher.LockNextEntityWorkItemAsync(TimeSpan.MaxValue, timeout.Token);
                Assert.IsNotNull(item);
                OrchestrationSession session = (OrchestrationSession)item.Session;

                // 2. Buffer a second signal before the worker sees drain.
                await service.SendTaskOrchestrationMessageAsync(Signal());
                await TestHelpers.WaitFor(() => session.PendingMessages.Count == 1, TimeSpan.FromSeconds(15));
                await TestHelpers.BeginMigrationDrainAsync(this.settings, this.migrationId);
                await TestHelpers.WaitFor(() => service.IsMigrationEnding, TimeSpan.FromSeconds(15));

                // 3. Leave the signal in the buffer when the dispatcher asks for more work.
                Assert.IsNull(await session.FetchNewOrchestrationMessagesAsync(item));
                Assert.AreEqual(1, session.PendingMessages.Count);
            }
            finally
            {
                await service.StopAsync();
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
