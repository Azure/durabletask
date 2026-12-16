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
    using System.Collections.Generic;
    using System.Linq;
    using System.Net;
    using System.Threading;
    using System.Threading.Tasks;
    using System.Runtime.Serialization;
    using Azure.Data.Tables;
    using Azure.Storage.Queues.Models;
    using DurableTask.AzureStorage.Messaging;
    using DurableTask.AzureStorage.Storage;
    using DurableTask.AzureStorage.Tracking;
    using DurableTask.Core;
    using DurableTask.Core.Exceptions;
    using DurableTask.Core.History;
    using DurableTask.Core.Query;
    using Microsoft.VisualStudio.TestTools.UnitTesting;
    using Newtonsoft.Json.Linq;

    /// <summary>
    /// Tests for the zero-downtime Azure Storage to DTS migration feature and its interaction with instance-table
    /// optimistic concurrency.
    /// </summary>
    [TestClass]
    public class MigrationTests
    {
        const string SequenceNumberPropertyName = "SequenceNumber";
        const string MigrationIdPropertyName = "MigrationId";
        const string SentinelRowKey = "sentinel";
        const long PriorMigrationSequenceNumber = 1000;

        [DataTestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task ControlQueueVisibility_MigrationCapsReceivesRenewalsAndAbandons(bool migrating)
        {
            TimeSpan configuredTimeout = TimeSpan.FromMinutes(2);
            var settings = new AzureStorageOrchestrationServiceSettings
            {
                PartitionCount = 1,
                StorageAccountClientProvider = new StorageAccountClientProvider(TestHelpers.GetTestStorageAccountConnectionString()),
                TaskHubName = $"migrvis{Guid.NewGuid():N}",
                ControlQueueVisibilityTimeout = configuredTimeout,
                WorkItemQueueVisibilityTimeout = configuredTimeout,
            };
            Guid migrationId = Guid.NewGuid();
            if (migrating)
            {
                await TestHelpers.CreateMigrationControlAsync(settings, migrationId);
            }
            using var service = migrating
                ? new AzureStorageOrchestrationService(settings, migrationId)
                : new AzureStorageOrchestrationService(settings);
            AzureStorageClient storage = AzureStorageClient.Create(settings, migrating ? migrationId : (Guid?)null);
            var manager = new MessageManager(settings, storage, settings.TaskHubName + "-largemessages");
            // Dedicated queues let us inspect receipts without the service listeners consuming our messages.
            var control = new ControlQueue(storage, settings.TaskHubName + "-test-control", manager);
            var activity = new WorkItemQueue(storage, settings.TaskHubName + "-test-activity", manager);
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
            bool started = false;
            try
            {
                await service.StartAsync();
                started = true;
                TimeSpan controlTimeout = migrating ? TimeSpan.FromSeconds(30) : configuredTimeout;
                Assert.AreEqual(controlTimeout, settings.ControlQueueVisibilityTimeout);
                Assert.AreEqual(configuredTimeout, settings.WorkItemQueueVisibilityTimeout);
                await control.CreateIfNotExistsAsync();
                await activity.CreateIfNotExistsAsync();
                var taskMessage = new TaskMessage
                {
                    OrchestrationInstance = new OrchestrationInstance { InstanceId = "target", ExecutionId = "execution" },
                    Event = new EventRaisedEvent(-1, "input") { Name = "event" },
                };
                await control.AddMessageAsync(taskMessage, taskMessage.OrchestrationInstance);
                await activity.AddMessageAsync(taskMessage, taskMessage.OrchestrationInstance);

                DateTimeOffset before = DateTimeOffset.UtcNow;
                MessageData message = (await control.GetMessagesAsync(timeout.Token)).Single();
                AssertVisibility(message.OriginalQueueMessage.NextVisibleOn!.Value, before, controlTimeout);
                before = DateTimeOffset.UtcNow;
                await control.RenewMessageAsync(message, session: null!);
                AssertVisibility(message.OriginalQueueMessage.NextVisibleOn!.Value, before, controlTimeout);

                // Cover ordinary backoff, the migration cap, the poison threshold, and very large dequeue counts.
                foreach (long dequeueCount in new[] { 1L, 5L, 10L, long.MaxValue })
                {
                    QueueMessage original = message.OriginalQueueMessage;
                    message.OriginalQueueMessage = QueuesModelFactory.QueueMessage(
                        original.MessageId, original.PopReceipt, original.Body, dequeueCount);
                    TimeSpan expected = TimeSpan.FromSeconds(Math.Min(
                        dequeueCount > 30 ? 600 : Math.Pow(2, dequeueCount), migrating ? 30 : 600));
                    before = DateTimeOffset.UtcNow;
                    await control.AbandonMessageAsync(message, "Testing control queue visibility timeout.");
                    AssertVisibility(message.OriginalQueueMessage.NextVisibleOn!.Value, before, expected);

                    // Deserialization failures abandon the raw message through a separate overload.
                    before = DateTimeOffset.UtcNow;
                    UpdateReceipt? receipt = await control.AbandonMessageAsync(message.OriginalQueueMessage, "Testing raw control message visibility timeout.");
                    Assert.IsNotNull(receipt);
                    AssertVisibility(receipt.NextVisibleOn, before, expected);
                    message.Update(receipt);
                }

                // Activity queue timeouts and backoff are independent of this control-queue change.
                before = DateTimeOffset.UtcNow;
                MessageData work = await activity.GetMessageAsync(timeout.Token);
                AssertVisibility(work.OriginalQueueMessage.NextVisibleOn!.Value, before, configuredTimeout);
                QueueMessage activityMessage = work.OriginalQueueMessage;
                work.OriginalQueueMessage = QueuesModelFactory.QueueMessage(
                    activityMessage.MessageId, activityMessage.PopReceipt, activityMessage.Body, dequeueCount: 10);
                before = DateTimeOffset.UtcNow;
                await activity.AbandonMessageAsync(work, "Testing activity queue visibility timeout.");
                AssertVisibility(work.OriginalQueueMessage.NextVisibleOn!.Value, before, TimeSpan.FromMinutes(10));

                if (migrating)
                {
                    await service.StopAsync();
                    started = false;
                    await TestHelpers.BeginMigrationDrainAsync(settings, migrationId);
                    await service.StartAsync();
                    started = true;
                    Assert.AreEqual(TimeSpan.FromSeconds(30), settings.ControlQueueVisibilityTimeout);
                }
            }
            finally
            {
                if (started)
                {
                    await service.StopAsync();
                }
                if (storage is MigratingAzureStorageClient migrationClient)
                {
                    await migrationClient.StopMigrationTokenRefreshAsync();
                }
                var queues = settings.StorageAccountClientProvider!.Queue.CreateClient(settings.StorageAccountClientProvider.Queue.CreateOptions());
                await queues.GetQueueClient(control.Name).DeleteIfExistsAsync();
                await queues.GetQueueClient(activity.Name).DeleteIfExistsAsync();
                using var cleanup = new AzureStorageOrchestrationService(settings);
                await cleanup.DeleteAsync();
            }

            static void AssertVisibility(DateTimeOffset nextVisible, DateTimeOffset before, TimeSpan expected)
            {
                // Storage timestamps have second precision. Check the actual server receipt, not just settings.
                Assert.IsTrue(nextVisible >= before.Add(expected).AddSeconds(-1), $"Visibility {nextVisible:O} was too short for {expected}.");
                Assert.IsTrue(nextVisible <= DateTimeOffset.UtcNow.Add(expected), $"Visibility {nextVisible:O} exceeded {expected}.");
            }
        }


        /// <summary>
        /// Instance-table ETag concurrency outside migration mode must not introduce migration sequence metadata.
        /// </summary>
        [DataTestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task UseInstanceTableEtagWithoutMigration_DoesNotWriteSequenceNumbers(bool hasPriorMigration)
        {
            string taskHubName = $"etagnomigration{Guid.NewGuid():N}";
            using TestOrchestrationHost host = TestHelpers.GetTestOrchestrationHost(
                enableExtendedSessions: false,
                modifySettingsAction: settings =>
                {
                    settings.TaskHubName = taskHubName;
                    settings.UseInstanceTableEtag = true;
                });

            await host.StartAsync();

            AzureStorageOrchestrationServiceSettings settings =
                TestHelpers.GetTestAzureStorageOrchestrationServiceSettings(enableExtendedSessions: false);
            settings.TaskHubName = taskHubName;
            var azureStorageClient = new AzureStorageClient(settings);
            string instanceId = $"etag-{Guid.NewGuid():N}";
            if (hasPriorMigration)
            {
                await SeedPriorMigrationAsync(azureStorageClient, instanceId, host.MigrationId, seedHistory: false);
            }

            TestOrchestrationClient client = await host.StartOrchestrationAsync(
                typeof(SimpleOrchestration),
                input: "world",
                instanceId: instanceId);
            OrchestrationState? status = await client.WaitForCompletionAsync(TimeSpan.FromSeconds(30));
            Assert.AreEqual(OrchestrationStatus.Completed, status?.OrchestrationStatus);

            await host.StopAsync();

            Assert.IsNull(
                await GetInstanceSequenceNumberAsync(azureStorageClient, client.InstanceId),
                "ETag-only mode should not add migration sequence metadata to the instance row.");
            Assert.IsNull(
                await GetSentinelSequenceNumberAsync(azureStorageClient, client.InstanceId),
                "ETag-only mode should not add migration sequence metadata to the history sentinel.");
        }

        /// <summary>
        /// Rewinding an orchestration while a migration is active must bump the instance's
        /// sequence number (and stamp the same value on the history sentinel row), and record the instance in the
        /// modified-instances queue so the migration process re-copies it. The rewind's effects are inspected
        /// immediately after the rewind (with the worker stopped) so the assertions are deterministic.
        /// </summary>
        [DataTestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task RewindDuringMigration_BumpsSequenceNumberAndEnqueuesInstance(bool hasPriorMigration)
        {
            using TestOrchestrationHost host = TestHelpers.GetTestOrchestrationHost(isMigrationActive: true, enableExtendedSessions: false);

            await host.StartAsync();

            // Run an orchestration that fails so that it can be rewound.
            RewindFailOrchestration.ShouldFail = true;
            TestOrchestrationClient client = await host.StartOrchestrationAsync(typeof(RewindFailOrchestration), input: "world");
            OrchestrationState? failedStatus = await client.WaitForCompletionAsync(TimeSpan.FromSeconds(60));
            Assert.AreEqual(OrchestrationStatus.Failed, failedStatus?.OrchestrationStatus);

            string instanceId = client.InstanceId;

            // Stop the worker so no further work items are processed. This makes the state observed immediately after
            // the rewind deterministic (otherwise the revived orchestration would keep bumping the sequence number).
            await host.StopAsync();

            AzureStorageOrchestrationServiceSettings settings = TestHelpers.GetTestAzureStorageOrchestrationServiceSettings(
                enableExtendedSessions: false);
            var azureStorageClient = new AzureStorageClient(settings);

            long? sequenceNumberBeforeRewind = await GetInstanceSequenceNumberAsync(azureStorageClient, instanceId);
            Assert.IsNotNull(sequenceNumberBeforeRewind, "The instance row should carry a sequence number while a migration is active.");
            if (hasPriorMigration)
            {
                await SeedPriorMigrationAsync(azureStorageClient, instanceId, host.MigrationId);
                sequenceNumberBeforeRewind = null;
            }

            // Drain all messages produced while the orchestration was running so the rewind's enqueue can be isolated.
            Queue[] modifiedInstancesQueues = GetModifiedInstancesQueues(azureStorageClient, settings);
            await DrainModifiedInstancesQueuesAsync(modifiedInstancesQueues);

            // Act: rewind the failed orchestration.
            RewindFailOrchestration.ShouldFail = false;
            await client.RewindAsync("rewind for migration test");

            JArray rewoundHistory = JArray.Parse(
                await host.service.GetOrchestrationHistoryAsync(instanceId, executionId: null));
            AssertHistoryEventTypes(
                rewoundHistory,
                EventType.ExecutionStarted,
                EventType.TaskScheduled,
                EventType.TaskCompleted,
                EventType.GenericEvent);

            // Assert: the rewind bumped the instance sequence number by exactly one...
            long? sequenceNumberAfterRewind = await GetInstanceSequenceNumberAsync(azureStorageClient, instanceId, host.MigrationId);
            Assert.AreEqual((sequenceNumberBeforeRewind ?? 0) + 1, sequenceNumberAfterRewind, "Rewind should increment only the current migration's sequence number.");

            // ...and stamped the same value on the history sentinel row so the two tables stay in sync.
            long? sentinelSequenceNumber = await GetSentinelSequenceNumberAsync(azureStorageClient, instanceId, host.MigrationId);
            Assert.AreEqual(sequenceNumberAfterRewind, sentinelSequenceNumber, "The history sentinel should carry the same sequence number as the instance row.");

            // ...and enqueued exactly one modified-instance message for this instance.
            List<ModifiedInstanceMessage> enqueued = await DrainModifiedInstancesQueuesAsync(modifiedInstancesQueues);
            Assert.AreEqual(1, enqueued.Count, "Rewind should enqueue the instance exactly once.");
            Assert.AreEqual(instanceId, enqueued[0].InstanceId);
            Assert.AreEqual(sequenceNumberAfterRewind, enqueued[0].SequenceNumber);

            var completionService = new AzureStorageOrchestrationService(settings, host.MigrationId);
            using var completionWorker = new TaskHubWorker(completionService, loggerFactory: settings.LoggerFactory);
            completionWorker.AddTaskOrchestrations(typeof(RewindFailOrchestration));
            completionWorker.AddTaskActivities(typeof(RewindFailActivity));
            await completionWorker.StartAsync();
            OrchestrationState? completedStatus = await client.WaitForCompletionAsync(TimeSpan.FromSeconds(60));
            Assert.AreEqual(OrchestrationStatus.Completed, completedStatus?.OrchestrationStatus);
            await completionWorker.StopAsync();
        }

        /// <summary>
        /// A failed orchestration can be rewound and complete successfully when storage migration is not active.
        /// </summary>
        [TestMethod]
        public async Task RewindOutsideMigration_CompletesSuccessfully()
        {
            using TestOrchestrationHost host = TestHelpers.GetTestOrchestrationHost(enableExtendedSessions: false);

            await host.StartAsync();

            RewindFailOnceOrchestration.ShouldFail = true;
            TestOrchestrationClient client = await host.StartOrchestrationAsync(
                typeof(RewindFailOnceOrchestration),
                input: "world");
            OrchestrationState? failedStatus = await client.WaitForCompletionAsync(TimeSpan.FromSeconds(60));
            Assert.AreEqual(OrchestrationStatus.Failed, failedStatus?.OrchestrationStatus);

            await host.StopAsync();

            AzureStorageOrchestrationServiceSettings settings =
                TestHelpers.GetTestAzureStorageOrchestrationServiceSettings(enableExtendedSessions: false);
            RewindFailOnceOrchestration.ShouldFail = false;
            await client.RewindAsync("rewind outside migration");

            var completionService = new AzureStorageOrchestrationService(settings);
            using var completionWorker = new TaskHubWorker(completionService, loggerFactory: settings.LoggerFactory);
            completionWorker.AddTaskOrchestrations(typeof(RewindFailOnceOrchestration));
            await completionWorker.StartAsync();
            OrchestrationState? completedStatus = await client.WaitForCompletionAsync(TimeSpan.FromSeconds(60));
            Assert.AreEqual(OrchestrationStatus.Completed, completedStatus?.OrchestrationStatus);
            await completionWorker.StopAsync();
        }

        /// <summary>
        /// A parent and its failed child can be rewound and complete successfully while migration is active.
        /// Rewind increments both instance sequence numbers and stamps the matching history sentinels.
        /// </summary>
        [DataTestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task RewindSubOrchestrationDuringMigration_CompletesParentAndChild(bool hasPriorMigration)
        {
            using TestOrchestrationHost host = TestHelpers.GetTestOrchestrationHost(isMigrationActive: true, enableExtendedSessions: false);

            await host.StartAsync();

            RewindFailOnceOrchestration.ShouldFail = true;
            string parentInstanceId = $"rewind-parent-{Guid.NewGuid():N}";
            string childInstanceId = $"rewind-child-{Guid.NewGuid():N}";
            TestOrchestrationClient client = await host.StartOrchestrationAsync(
                typeof(FailingRewindParentOrchestration),
                input: childInstanceId,
                instanceId: parentInstanceId);
            OrchestrationState? failedStatus = await client.WaitForCompletionAsync(TimeSpan.FromSeconds(60));
            Assert.AreEqual(OrchestrationStatus.Failed, failedStatus?.OrchestrationStatus);

            await host.StopAsync();

            AzureStorageOrchestrationServiceSettings settings =
                TestHelpers.GetTestAzureStorageOrchestrationServiceSettings(enableExtendedSessions: false);

            var azureStorageClient = new AzureStorageClient(settings);
            long? parentSequenceNumberBeforeRewind = await GetInstanceSequenceNumberAsync(azureStorageClient, parentInstanceId);
            long? childSequenceNumberBeforeRewind = await GetInstanceSequenceNumberAsync(azureStorageClient, childInstanceId);
            Assert.IsNotNull(parentSequenceNumberBeforeRewind, "The parent instance should carry a migration sequence number.");
            Assert.IsNotNull(childSequenceNumberBeforeRewind, "The child instance should carry a migration sequence number.");
            if (hasPriorMigration)
            {
                await SeedPriorMigrationAsync(azureStorageClient, parentInstanceId, host.MigrationId);
                await SeedPriorMigrationAsync(azureStorageClient, childInstanceId, host.MigrationId);
                parentSequenceNumberBeforeRewind = null;
                childSequenceNumberBeforeRewind = null;
            }

            RewindFailOnceOrchestration.ShouldFail = false;
            await client.RewindAsync("rewind parent and child during migration");

            // The worker is stopped, so only rewind should increment these sequence numbers.
            long? parentSequenceNumberAfterRewind = await GetInstanceSequenceNumberAsync(azureStorageClient, parentInstanceId, host.MigrationId);
            long? childSequenceNumberAfterRewind = await GetInstanceSequenceNumberAsync(azureStorageClient, childInstanceId, host.MigrationId);
            Assert.AreEqual(
                (parentSequenceNumberBeforeRewind ?? 0) + 1,
                parentSequenceNumberAfterRewind,
                "Rewind should bump the parent instance sequence number by one.");
            Assert.AreEqual(
                (childSequenceNumberBeforeRewind ?? 0) + 1,
                childSequenceNumberAfterRewind,
                "Rewind should bump the child instance sequence number by one.");
            Assert.AreEqual(
                parentSequenceNumberAfterRewind,
                await GetSentinelSequenceNumberAsync(azureStorageClient, parentInstanceId, host.MigrationId),
                "The parent history sentinel should match the parent instance sequence number.");
            Assert.AreEqual(
                childSequenceNumberAfterRewind,
                await GetSentinelSequenceNumberAsync(azureStorageClient, childInstanceId, host.MigrationId),
                "The child history sentinel should match the child instance sequence number.");

            JArray rewoundParentHistory = JArray.Parse(
                await host.service.GetOrchestrationHistoryAsync(parentInstanceId, executionId: null));
            AssertHistoryEventTypes(
                rewoundParentHistory,
                EventType.ExecutionStarted,
                EventType.SubOrchestrationInstanceCreated,
                EventType.GenericEvent,
                EventType.GenericEvent);

            JArray rewoundChildHistory = JArray.Parse(
                await host.service.GetOrchestrationHistoryAsync(childInstanceId, executionId: null));
            AssertHistoryEventTypes(
                rewoundChildHistory,
                EventType.ExecutionStarted,
                EventType.GenericEvent);

            OrchestrationState? rewoundChildStatus =
                await host.service.GetOrchestrationStateAsync(childInstanceId, executionId: null);
            Assert.IsNotNull(rewoundChildStatus);
            Assert.AreEqual(OrchestrationStatus.Pending, rewoundChildStatus.OrchestrationStatus);
            Assert.AreEqual(parentInstanceId, rewoundChildStatus.ParentInstance.OrchestrationInstance.InstanceId);

            var completionService = new AzureStorageOrchestrationService(settings, host.MigrationId);
            using var completionWorker = new TaskHubWorker(completionService, loggerFactory: settings.LoggerFactory);
            completionWorker.AddTaskOrchestrations(
                typeof(FailingRewindParentOrchestration),
                typeof(RewindFailOnceOrchestration));
            await completionWorker.StartAsync();
            OrchestrationState? completedParentStatus = await client.WaitForCompletionAsync(TimeSpan.FromSeconds(60));
            Assert.AreEqual(OrchestrationStatus.Completed, completedParentStatus?.OrchestrationStatus);

            OrchestrationState? completedChildStatus =
                await host.service.GetOrchestrationStateAsync(childInstanceId, executionId: null);
            Assert.IsNotNull(completedChildStatus);
            Assert.AreEqual(OrchestrationStatus.Completed, completedChildStatus.OrchestrationStatus);
            Assert.AreEqual(parentInstanceId, completedChildStatus.ParentInstance.OrchestrationInstance.InstanceId);
            await completionWorker.StopAsync();
        }

        /// <summary>
        /// Terminating a pending orchestration while a migration is active must bump the instance's sequence number and
        /// record the instance in the modified-instances queue. The termination is applied by the worker (there is no
        /// history to rewrite for a never-started instance), so the assertions are made after the instance reaches the
        /// terminal state and the worker is stopped.
        /// </summary>
        [DataTestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task TerminatePendingDuringMigration_BumpsSequenceNumberAndEnqueuesInstance(bool hasPriorMigration)
        {
            using TestOrchestrationHost host = TestHelpers.GetTestOrchestrationHost(isMigrationActive: true, enableExtendedSessions: false);

            await host.StartAsync();

            // Schedule a start time far in the future so the orchestration stays Pending (its ExecutionStarted message
            // is not yet visible) when it is terminated. This exercises the "terminate a pending orchestration" path.
            TestOrchestrationClient client = await host.StartOrchestrationAsync(
                typeof(PendingOrchestration), input: 0, startAt: DateTime.UtcNow.AddMinutes(5));
            await client.WaitForStatusChange(TimeSpan.FromSeconds(10), OrchestrationStatus.Pending);

            string instanceId = client.InstanceId;

            AzureStorageOrchestrationServiceSettings settings = TestHelpers.GetTestAzureStorageOrchestrationServiceSettings(
                enableExtendedSessions: false);
            var azureStorageClient = new AzureStorageClient(settings);

            // Read the pending instance's sequence number (assigned when it was created) as the baseline.
            long? sequenceNumberBeforeTermination = await GetInstanceSequenceNumberAsync(azureStorageClient, instanceId);
            if (hasPriorMigration)
            {
                await SeedPriorMigrationAsync(azureStorageClient, instanceId, host.MigrationId, seedHistory: false);
                sequenceNumberBeforeTermination = null;
            }

            // Drain the message enqueued when the instance was created so the termination's enqueue can be isolated.
            Queue[] modifiedInstancesQueues = GetModifiedInstancesQueues(azureStorageClient, settings);
            await DrainModifiedInstancesQueuesAsync(modifiedInstancesQueues);

            // Act: terminate the pending orchestration and wait for it to reach the terminal state.
            await client.TerminateAsync("terminate for migration test");
            OrchestrationState? terminatedStatus = await client.WaitForCompletionAsync(TimeSpan.FromSeconds(30));
            Assert.AreEqual(OrchestrationStatus.Terminated, terminatedStatus?.OrchestrationStatus);

            // Stop the worker so the observed state is deterministic (the scheduled start message never fires).
            await host.StopAsync();

            // Assert: termination bumped the instance sequence number by one...
            long? sequenceNumberAfterTermination = await GetInstanceSequenceNumberAsync(azureStorageClient, instanceId, host.MigrationId);
            Assert.AreEqual((sequenceNumberBeforeTermination ?? 0) + 1, sequenceNumberAfterTermination, "Terminating a pending orchestration should bump the instance sequence number by one.");

            // ...and (since the instance never ran) there is no history at all.
            Assert.IsFalse(await HistoryExistsAsync(azureStorageClient, instanceId), "A terminated pending orchestration should have no history.");

            // ...and enqueued exactly one modified-instance message for this instance.
            List<ModifiedInstanceMessage> enqueued = await DrainModifiedInstancesQueuesAsync(modifiedInstancesQueues);
            Assert.AreEqual(1, enqueued.Count, "Termination should enqueue the instance exactly once.");
            Assert.AreEqual(instanceId, enqueued[0].InstanceId);
            Assert.AreEqual(sequenceNumberAfterTermination, enqueued[0].SequenceNumber);
        }

        /// <summary>
        /// Creating a brand-new orchestration while a migration is active must set its sequence number to 1 and record
        /// the instance in the modified-instances queue. A future scheduled start keeps the instance Pending so that
        /// only the effect of creating it is observed (it never runs).
        /// </summary>
        [DataTestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task CreateDuringMigration_SetsSequenceNumberToOneAndEnqueuesInstance(bool hasPriorMigration)
        {
            using TestOrchestrationHost host = TestHelpers.GetTestOrchestrationHost(isMigrationActive: true, enableExtendedSessions: false);

            await host.StartAsync();

            AzureStorageOrchestrationServiceSettings settings = TestHelpers.GetTestAzureStorageOrchestrationServiceSettings(
                enableExtendedSessions: false);
            var azureStorageClient = new AzureStorageClient(settings);
            string instanceId = $"migration-create-{Guid.NewGuid():N}";
            if (hasPriorMigration)
            {
                await SeedPriorMigrationAsync(azureStorageClient, instanceId, host.MigrationId, seedHistory: false);
            }

            // Schedule a start time far in the future so the orchestration stays Pending and never runs.
            TestOrchestrationClient client = await host.StartOrchestrationAsync(
                typeof(SimpleOrchestration), input: "world", instanceId: instanceId, startAt: DateTime.UtcNow.AddMinutes(5));
            await client.WaitForStatusChange(TimeSpan.FromSeconds(10), OrchestrationStatus.Pending);

            await host.StopAsync();

            long? sequenceNumber = await GetInstanceSequenceNumberAsync(azureStorageClient, instanceId, host.MigrationId);
            Assert.AreEqual(1, sequenceNumber, "Creating a brand-new orchestration should set the sequence number to 1.");

            // The instance was only created (it never ran), so there is no history.
            Assert.IsFalse(await HistoryExistsAsync(azureStorageClient, instanceId), "A newly created, unstarted orchestration should have no history.");

            Queue[] modifiedInstancesQueues = GetModifiedInstancesQueues(azureStorageClient, settings);
            List<ModifiedInstanceMessage> enqueued = await DrainModifiedInstancesQueuesAsync(modifiedInstancesQueues);
            Assert.AreEqual(1, enqueued.Count, "Creating the instance should enqueue it exactly once.");
            Assert.AreEqual(instanceId, enqueued[0].InstanceId);
            Assert.AreEqual(sequenceNumber, enqueued[0].SequenceNumber);
        }

        /// <summary>
        /// Recreating a completed orchestration (same instance ID, new generation) while a migration is active must
        /// bump the instance's sequence number by one and record the instance in the modified-instances queue. The
        /// recreate overwrites the instance row synchronously in the create call, so (with the worker stopped) its
        /// effect is observed immediately without the recreated generation running.
        /// </summary>
        [DataTestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task RecreateDuringMigration_BumpsSequenceNumberAndEnqueuesInstance(bool hasPriorMigration)
        {
            using TestOrchestrationHost host = TestHelpers.GetTestOrchestrationHost(isMigrationActive: true, enableExtendedSessions: false);

            await host.StartAsync();

            string instanceId = $"migration-recreate-{Guid.NewGuid():N}";

            // Run an orchestration to completion so the instance row carries a sequence number.
            TestOrchestrationClient client = await host.StartOrchestrationAsync(typeof(SimpleOrchestration), input: "world", instanceId: instanceId);
            OrchestrationState? status = await client.WaitForCompletionAsync(TimeSpan.FromSeconds(30));
            Assert.AreEqual(OrchestrationStatus.Completed, status?.OrchestrationStatus);

            // Stop the worker so the recreate's synchronous effect is observed deterministically.
            await host.StopAsync();

            AzureStorageOrchestrationServiceSettings settings = TestHelpers.GetTestAzureStorageOrchestrationServiceSettings(
                enableExtendedSessions: false);
            var azureStorageClient = new AzureStorageClient(settings);

            long? sequenceNumberBeforeRecreate = await GetInstanceSequenceNumberAsync(azureStorageClient, instanceId);
            Assert.IsNotNull(sequenceNumberBeforeRecreate, "The completed instance should carry a sequence number while a migration is active.");
            Guid sentinelMigrationId = host.MigrationId;
            if (hasPriorMigration)
            {
                sentinelMigrationId = await SeedPriorMigrationAsync(azureStorageClient, instanceId, host.MigrationId);
                sequenceNumberBeforeRecreate = null;
            }
            long? sentinelSequenceNumberBeforeRecreate = await GetSentinelSequenceNumberAsync(azureStorageClient, instanceId, sentinelMigrationId);

            // Drain the messages produced by the first run so the recreate's enqueue can be isolated.
            Queue[] modifiedInstancesQueues = GetModifiedInstancesQueues(azureStorageClient, settings);
            await DrainModifiedInstancesQueuesAsync(modifiedInstancesQueues);

            // Act: recreate the completed orchestration under the same instance ID (a new generation).
            await host.StartOrchestrationAsync(typeof(SimpleOrchestration), input: "again", instanceId: instanceId);

            // Assert: the recreate bumped the instance sequence number by one...
            long? sequenceNumberAfterRecreate = await GetInstanceSequenceNumberAsync(azureStorageClient, instanceId, host.MigrationId);
            Assert.AreEqual((sequenceNumberBeforeRecreate ?? 0) + 1, sequenceNumberAfterRecreate, "Recreating an orchestration should increment only the current migration's sequence number.");

            // ...while leaving the previous generation's history sentinel untouched (the recreate rewrites only the
            // instance row; the sentinel realigns once the new generation runs its first checkpoint).
            long? sentinelSequenceNumber = await GetSentinelSequenceNumberAsync(azureStorageClient, instanceId, sentinelMigrationId);
            Assert.AreEqual(sentinelSequenceNumberBeforeRecreate, sentinelSequenceNumber, "The recreate should not change the previous generation's history sentinel.");

            // ...and enqueued the instance exactly once for the new generation.
            List<ModifiedInstanceMessage> enqueued = await DrainModifiedInstancesQueuesAsync(modifiedInstancesQueues);
            Assert.AreEqual(1, enqueued.Count, "Recreate should enqueue the instance exactly once.");
            Assert.AreEqual(instanceId, enqueued[0].InstanceId);
            Assert.AreEqual(sequenceNumberAfterRecreate, enqueued[0].SequenceNumber);
        }

        /// <summary>
        /// Running an orchestration to completion while a migration is active must produce a sequence number and an
        /// enqueue count equal to 1 (for the create) plus one per orchestration episode (each episode commits one
        /// checkpoint, which bumps the sequence number and enqueues the instance). A dedicated task hub isolates the
        /// exact enqueue count.
        /// </summary>
        [DataTestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task CompletedOrchestrationDuringMigration_SequenceNumberAndEnqueuesMatchCreatePlusEpisodes(bool hasPriorMigration)
        {
            string taskHubName = $"migrepisodes{Guid.NewGuid():N}";
            using TestOrchestrationHost host = TestHelpers.GetTestOrchestrationHost(isMigrationActive: true,
                enableExtendedSessions: false,
                modifySettingsAction: settings =>
                {
                    settings.TaskHubName = taskHubName;
                });

            await host.StartAsync();

            AzureStorageOrchestrationServiceSettings settings = TestHelpers.GetTestAzureStorageOrchestrationServiceSettings(
                enableExtendedSessions: false);
            settings.TaskHubName = taskHubName;
            var azureStorageClient = new AzureStorageClient(settings);
            string instanceId = $"migration-episodes-{Guid.NewGuid():N}";
            if (hasPriorMigration)
            {
                await SeedPriorMigrationAsync(azureStorageClient, instanceId, host.MigrationId);
            }

            TestOrchestrationClient client = await host.StartOrchestrationAsync(typeof(MultiEpisodeOrchestration), input: "world", instanceId: instanceId);
            OrchestrationState? status = await client.WaitForCompletionAsync(TimeSpan.FromSeconds(60));
            Assert.AreEqual(OrchestrationStatus.Completed, status?.OrchestrationStatus);

            // Stop the worker so the observed state is stable.
            await host.StopAsync();

            // Each episode (OrchestratorStarted event) corresponds to one checkpoint.
            int episodeCount = await GetEpisodeCountAsync(azureStorageClient, instanceId);
            Assert.IsTrue(episodeCount >= 2, "The orchestration should have run for multiple episodes.");

            long expected = 1 + episodeCount;

            long? sequenceNumber = await GetInstanceSequenceNumberAsync(azureStorageClient, instanceId, host.MigrationId);
            Assert.AreEqual(expected, sequenceNumber, "Sequence number should be 1 for the create plus one per episode.");

            // The history sentinel is stamped with the same sequence number as the instance row on every checkpoint.
            long? sentinelSequenceNumber = await GetSentinelSequenceNumberAsync(azureStorageClient, instanceId, host.MigrationId);
            Assert.AreEqual(sequenceNumber, sentinelSequenceNumber, "The history sentinel should carry the same sequence number as the instance row.");

            Queue[] modifiedInstancesQueues = GetModifiedInstancesQueues(azureStorageClient, settings);
            List<ModifiedInstanceMessage> enqueued = await DrainModifiedInstancesQueuesAsync(modifiedInstancesQueues);
            Assert.AreEqual(expected, enqueued.Count, "The instance should be enqueued once for the create and once per episode.");
            Assert.IsTrue(enqueued.All(message => message.InstanceId == instanceId), "Every enqueued message should be for this instance.");
            CollectionAssert.AreEquivalent(
                Enumerable.Range(1, (int)expected).Select(value => (long)value).ToList(),
                enqueued.Select(message => message.SequenceNumber).ToList());
        }

        /// <summary>
        /// A work-item checkpoint must advance from the history sentinel sequence when the instance row is stale.
        /// This models a worker fetching history after another checkpoint committed but fetching the instance row
        /// before that checkpoint's instance update, and/or a worker fetching history after one or more crashes between
        /// history and instance updates by prior workers.
        /// </summary>
        [TestMethod]
        public async Task WorkItemCommit_InstanceSequenceBehindHistory_UsesHistorySequenceNumberPlusOne()
        {
            string taskHubName = $"mighseq{Guid.NewGuid():N}";
            using TestOrchestrationHost host = TestHelpers.GetTestOrchestrationHost(isMigrationActive: true,
                enableExtendedSessions: false,
                modifySettingsAction: settings =>
                {
                    settings.TaskHubName = taskHubName;
                });

            await host.StartAsync();

            TestOrchestrationClient client = await host.StartOrchestrationAsync(
                typeof(WaitForExternalEventOrchestration),
                input: "initial");
            await client.WaitForStatusChange(TimeSpan.FromSeconds(30), OrchestrationStatus.Running);

            AzureStorageOrchestrationServiceSettings settings =
                TestHelpers.GetTestAzureStorageOrchestrationServiceSettings(enableExtendedSessions: false);
            settings.TaskHubName = taskHubName;
            var azureStorageClient = new AzureStorageClient(settings);
            string instanceId = client.InstanceId;

            long? sentinelSequenceNumber = await GetSentinelSequenceNumberAsync(azureStorageClient, instanceId);
            Assert.IsNotNull(sentinelSequenceNumber, "The waiting orchestration should have committed its first checkpoint.");
            Assert.AreEqual(
                sentinelSequenceNumber,
                await GetInstanceSequenceNumberAsync(azureStorageClient, instanceId),
                "The instance and history sequence numbers should initially match.");

            Queue[] modifiedInstancesQueues = GetModifiedInstancesQueues(azureStorageClient, settings);
            await DrainModifiedInstancesQueuesAsync(modifiedInstancesQueues);

            // Simulate the history-new/instance-old prefetch window by moving only the instance sequence back.
            Table instanceTable = azureStorageClient.GetTableReference(settings.InstanceTableName);
            var staleInstanceEntity = new TableEntity(KeySanitation.EscapePartitionKey(instanceId), string.Empty)
            {
                [SequenceNumberPropertyName] = sentinelSequenceNumber.Value - 2,
            };
            await instanceTable.MergeEntityAsync(staleInstanceEntity, Azure.ETag.All);

            await client.RaiseEventAsync("Complete", "done");
            OrchestrationState? completed = await client.WaitForCompletionAsync(TimeSpan.FromSeconds(30));
            Assert.AreEqual(OrchestrationStatus.Completed, completed?.OrchestrationStatus);

            await host.StopAsync();

            long expectedSequenceNumber = sentinelSequenceNumber.Value + 1;
            Assert.AreEqual(
                expectedSequenceNumber,
                await GetInstanceSequenceNumberAsync(azureStorageClient, instanceId, host.MigrationId),
                "The checkpoint should advance from the greater history sequence number.");
            Assert.AreEqual(
                expectedSequenceNumber,
                await GetSentinelSequenceNumberAsync(azureStorageClient, instanceId, host.MigrationId),
                "The history sentinel should match the new checkpoint's migration and sequence number.");

            ModifiedInstanceMessage enqueued = AssertSingle(
                await DrainModifiedInstancesQueuesAsync(modifiedInstancesQueues),
                "The completing work item should enqueue exactly one modified-instance message.");
            Assert.AreEqual(instanceId, enqueued.InstanceId);
            Assert.AreEqual(expectedSequenceNumber, enqueued.SequenceNumber);
        }

        /// <summary>
        /// Exercises the completed-orchestration recovery path (UpdateInstanceStatusForCompletedOrchestrationAsync):
        /// when the history table shows a terminal state but the instance table lags behind (as after a crash between
        /// the two writes), locking the next work item reconciles the instance row. During a migration this must bump
        /// the instance row's sequence number to match the history sentinel and enqueue the instance. Modeled on
        /// TestWorkerFailingDuringCompleteWorkItemCallCompletedOrchestration.
        /// </summary>
        [TestMethod]
        public async Task CompletedRecoveryDuringMigration_MatchesSentinelSequenceNumberAndEnqueuesInstance()
        {
            string taskHubName = $"migrrecovery{Guid.NewGuid():N}";
            using TestOrchestrationHost host = TestHelpers.GetTestOrchestrationHost(isMigrationActive: true,
                enableExtendedSessions: false,
                modifySettingsAction: settings =>
                {
                    settings.TaskHubName = taskHubName;
                });

            await host.StartAsync();

            TestOrchestrationClient client = await host.StartOrchestrationAsync(typeof(SimpleOrchestration), input: "world");
            OrchestrationState? status = await client.WaitForCompletionAsync(TimeSpan.FromSeconds(30));
            Assert.AreEqual(OrchestrationStatus.Completed, status?.OrchestrationStatus);

            string instanceId = client.InstanceId;
            AzureStorageOrchestrationServiceSettings settings = TestHelpers.GetTestAzureStorageOrchestrationServiceSettings(
                enableExtendedSessions: false);
            settings.TaskHubName = taskHubName;
            var azureStorageClient = new AzureStorageClient(settings);

            // After completion the instance row and history sentinel carry the same sequence number.
            long? sentinelSequenceNumber = await GetSentinelSequenceNumberAsync(azureStorageClient, instanceId);
            Assert.IsNotNull(sentinelSequenceNumber, "The completed instance should have a history sentinel sequence number.");
            Assert.AreEqual(sentinelSequenceNumber, await GetInstanceSequenceNumberAsync(azureStorageClient, instanceId));

            // Clear the messages produced by the run so the recovery's enqueue can be isolated.
            Queue[] modifiedInstancesQueues = GetModifiedInstancesQueues(azureStorageClient, settings);
            await DrainModifiedInstancesQueuesAsync(modifiedInstancesQueues);

            // Simulate one or more crashes between the history checkpoint and the instance-table update: the history
            // sentinel holds the final sequence number, but the instance row is stale (Running, and behind in sequence number).
            Table instanceTable = azureStorageClient.GetTableReference(settings.InstanceTableName);
            var staleInstanceEntity = new TableEntity(KeySanitation.EscapePartitionKey(instanceId), string.Empty)
            {
                ["RuntimeStatus"] = OrchestrationStatus.Running.ToString("G"),
                [SequenceNumberPropertyName] = sentinelSequenceNumber.Value - 2,
            };
            await instanceTable.MergeEntityAsync(staleInstanceEntity, Azure.ETag.All);

            // Raising an event locks the next work item, which detects the stale instance row and reconciles it.
            await client.RaiseEventAsync("Recover", "please");

            DateTime deadline = DateTime.UtcNow.AddSeconds(30);
            OrchestrationState? recovered = null;
            while (DateTime.UtcNow < deadline)
            {
                recovered = await client.GetStatusAsync();
                if (recovered?.OrchestrationStatus == OrchestrationStatus.Completed)
                {
                    break;
                }

                await Task.Delay(TimeSpan.FromMilliseconds(200));
            }

            Assert.AreEqual(OrchestrationStatus.Completed, recovered?.OrchestrationStatus, "The recovery should reconcile the instance row back to Completed.");

            await host.StopAsync();

            // The recovery bumped the instance row's sequence number back up to match the history sentinel.
            long? instanceSequenceNumberAfterRecovery = await GetInstanceSequenceNumberAsync(azureStorageClient, instanceId, host.MigrationId);
            long? sentinelSequenceNumberAfterRecovery = await GetSentinelSequenceNumberAsync(azureStorageClient, instanceId, host.MigrationId);
            Assert.AreEqual(sentinelSequenceNumber, instanceSequenceNumberAfterRecovery, "Recovery should set the instance sequence number to match the sentinel.");
            Assert.AreEqual(sentinelSequenceNumberAfterRecovery, instanceSequenceNumberAfterRecovery, "The instance and history sentinel sequence numbers should match after recovery.");

            // The recovery enqueued the instance exactly once for the completed generation.
            List<ModifiedInstanceMessage> enqueued = await DrainModifiedInstancesQueuesAsync(modifiedInstancesQueues);
            Assert.AreEqual(1, enqueued.Count, "Recovery should enqueue the instance exactly once.");
            Assert.AreEqual(instanceId, enqueued[0].InstanceId);
            Assert.AreEqual(instanceSequenceNumberAfterRecovery, enqueued[0].SequenceNumber);
        }

        /// <summary>
        /// Confirms that every public API guarded by ThrowIfMigrationEnding rejects requests with
        /// <see cref="OrchestrationServiceUnavailableException"/> whether the service discovers drain at startup
        /// or through its running renewal loop (so callers are redirected to the new backend).
        /// </summary>
        [DataTestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task MigrationEnding_RejectsGuardedPublicApiRequests(bool alreadyStarted)
        {
            var settings = new AzureStorageOrchestrationServiceSettings
            {
                PartitionCount = 1,
                StorageAccountClientProvider = new StorageAccountClientProvider(TestHelpers.GetTestStorageAccountConnectionString()),
                TaskHubName = $"migrend{Guid.NewGuid():N}",
                ExtendedSessionsEnabled = false,
            };

            Guid migrationId = Guid.NewGuid();
            AzureStorageOrchestrationService? service = null;
            try
            {
                await TestHelpers.CreateMigrationControlAsync(settings, migrationId);
                service = new AzureStorageOrchestrationService(settings, migrationId);
                AzureStorageOrchestrationService svc = service;
                if (alreadyStarted)
                {
                    await svc.StartAsync();
                }
                DateTimeOffset finalExpiry = await TestHelpers.BeginMigrationDrainAsync(settings, migrationId);
                if (alreadyStarted)
                {
                    await TestHelpers.WaitFor(() => svc.IsMigrationEnding, TimeSpan.FromSeconds(10));
                }
                else
                {
                    await svc.StartAsync();
                }

                var provider = settings.StorageAccountClientProvider!.Table;
                var control = new AzureStorageMigration(provider.CreateClient(provider.CreateOptions()), settings.TaskHubName);
                await TestHelpers.CreateMigrationControlAsync(settings, migrationId);
                AzureStorageMigration.Gate gate = (await control.ReadAsync(default, migrationId))!;
                Assert.IsTrue(gate.IsMigrationEnding, "Startup or creation retries must not reopen the gate.");
                Assert.AreEqual(finalExpiry, gate.AccessExpiresAt);

                var instance = new OrchestrationInstance { InstanceId = "instance_id", ExecutionId = "execution_id" };
                var creationMessage = new TaskMessage
                {
                    OrchestrationInstance = instance,
                    Event = new ExecutionStartedEvent(-1, "input") { Name = "orchestration", Version = string.Empty, OrchestrationInstance = instance },
                };
                var message = new TaskMessage { OrchestrationInstance = instance, Event = new GenericEvent(-1, "event") };
                var workItem = new TaskOrchestrationWorkItem { InstanceId = "instance_id" };
                var activityWorkItem = new TaskActivityWorkItem { Id = "activity_id", TaskMessage = message };
                var emptyMessages = new List<TaskMessage>();
                var runtimeStatuses = new[] { OrchestrationStatus.Completed };
                var condition = new OrchestrationInstanceStatusQueryCondition();

                // Client and worker calls must stop when migration ends.
                var guardedApis = new (string Name, Func<Task> Invoke)[]
                {
                    ("CreateTaskOrchestrationAsync(message)", () => svc.CreateTaskOrchestrationAsync(creationMessage)),
                    ("CreateTaskOrchestrationAsync(message, dedupeStatuses)", () => svc.CreateTaskOrchestrationAsync(creationMessage, null)),
                    ("SendTaskOrchestrationMessageAsync", () => svc.SendTaskOrchestrationMessageAsync(message)),
                    ("SendTaskOrchestrationMessageBatchAsync", () => svc.SendTaskOrchestrationMessageBatchAsync(message)),
                    ("GetOrchestrationStateAsync(instanceId, allExecutions)", () => svc.GetOrchestrationStateAsync("instance_id", true)),
                    ("GetOrchestrationStateAsync(instanceId, executionId)", () => svc.GetOrchestrationStateAsync("instance_id", "execution_id")),
                    ("GetOrchestrationStateAsync(instanceId, allExecutions, fetchInput)", () => svc.GetOrchestrationStateAsync("instance_id", true, true)),
                    ("GetOrchestrationStateAsync(cancellationToken)", () => svc.GetOrchestrationStateAsync(CancellationToken.None)),
                    ("GetOrchestrationStateAsync(createdTimeFrom, createdTimeTo, runtimeStatus, ct)", () => svc.GetOrchestrationStateAsync(DateTime.MinValue, DateTime.MaxValue, runtimeStatuses, CancellationToken.None)),
                    ("GetOrchestrationStateAsync(createdTimeFrom, createdTimeTo, runtimeStatus, top, continuationToken, ct)", () => svc.GetOrchestrationStateAsync(DateTime.MinValue, DateTime.MaxValue, runtimeStatuses, 10, null, CancellationToken.None)),
                    ("GetOrchestrationStateAsync(condition, top, continuationToken, ct)", () => svc.GetOrchestrationStateAsync(condition, 10, null, CancellationToken.None)),
                    ("GetOrchestrationWithQueryAsync", () => svc.GetOrchestrationWithQueryAsync(new OrchestrationQuery(), CancellationToken.None)),
                    ("ForceTerminateTaskOrchestrationAsync", () => svc.ForceTerminateTaskOrchestrationAsync("instance_id", "reason")),
                    ("RewindTaskOrchestrationAsync", () => svc.RewindTaskOrchestrationAsync("instance_id", "reason")),
                    ("GetOrchestrationHistoryAsync", () => svc.GetOrchestrationHistoryAsync("instance_id", "execution_id")),
                    ("PurgeInstanceHistoryAsync(instanceId)", () => svc.PurgeInstanceHistoryAsync("instance_id")),
                    ("PurgeInstanceHistoryAsync(createdTimeFrom, createdTimeTo, runtimeStatus)", () => svc.PurgeInstanceHistoryAsync(DateTime.MinValue, DateTime.MaxValue, runtimeStatuses)),
                    ("IOrchestrationServicePurgeClient.PurgeInstanceStateAsync(instanceId)", () => ((IOrchestrationServicePurgeClient)svc).PurgeInstanceStateAsync("instance_id")),
                    ("IOrchestrationServicePurgeClient.PurgeInstanceStateAsync(filter)", () => ((IOrchestrationServicePurgeClient)svc).PurgeInstanceStateAsync(new PurgeInstanceFilter(DateTime.MinValue, DateTime.MaxValue, runtimeStatuses))),
                    ("WaitForOrchestrationAsync", () => svc.WaitForOrchestrationAsync("instance_id", "execution_id", TimeSpan.FromSeconds(1), CancellationToken.None)),
                    ("PurgeOrchestrationHistoryAsync", () => svc.PurgeOrchestrationHistoryAsync(DateTime.MinValue, OrchestrationStateTimeRangeFilterType.OrchestrationCreatedTimeFilter)),
                    ("CompleteTaskOrchestrationWorkItemAsync", () => svc.CompleteTaskOrchestrationWorkItemAsync(workItem, null, emptyMessages, emptyMessages, emptyMessages, null, null)),
                    ("RenewTaskOrchestrationWorkItemLockAsync", () => svc.RenewTaskOrchestrationWorkItemLockAsync(workItem)),
                    ("AbandonTaskOrchestrationWorkItemAsync", () => svc.AbandonTaskOrchestrationWorkItemAsync(workItem)),
                    ("ReleaseTaskOrchestrationWorkItemAsync", () => svc.ReleaseTaskOrchestrationWorkItemAsync(workItem)),
                    ("CompleteTaskActivityWorkItemAsync", () => svc.CompleteTaskActivityWorkItemAsync(activityWorkItem, message)),
                    ("RenewTaskActivityWorkItemLockAsync", () => svc.RenewTaskActivityWorkItemLockAsync(activityWorkItem)),
                    ("AbandonTaskActivityWorkItemAsync", () => svc.AbandonTaskActivityWorkItemAsync(activityWorkItem)),
                };

                foreach ((string name, Func<Task> invoke) in guardedApis)
                {
                    await Assert.ThrowsExceptionAsync<OrchestrationServiceUnavailableException>(
                        invoke,
                        $"{name} should reject requests with {nameof(OrchestrationServiceUnavailableException)} while the migration is ending.");
                }
            }
            finally
            {
                if (service != null)
                {
                    try
                    {
                        await service.StopAsync(isForced: true);
                    }
                    catch
                    {
                        // Ignore shutdown errors so the real test failure (if any) is not masked.
                    }
                }
            }
        }

        /// <summary>
        /// Recreating a completed instance that was subsequently purged, then running the recreated generation to
        /// completion, while a migration is active, must carry the sequence number forward across the whole lifecycle:
        /// create (1), complete (2), purge (3), recreate-create (4), recreate-complete (5) — a final sequence number of
        /// 5, a matching history sentinel, and one enqueue at each of those five steps. This is deterministic only
        /// because the purge tombstone retains the execution ID/generation, which makes the recreate's ExecutionStarted
        /// defer until its instance row is written (rather than racing it); a regression there would flake this test.
        /// A dedicated task hub isolates the exact enqueue count.
        /// </summary>
        [DataTestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task RecreatePurgedCompletedInstanceDuringMigration_HasExpectedSequenceNumberAndEnqueues(bool hasPriorMigration)
        {
            string taskHubName = $"migrrp{Guid.NewGuid():N}";
            using TestOrchestrationHost host = TestHelpers.GetTestOrchestrationHost(isMigrationActive: true,
                enableExtendedSessions: false,
                modifySettingsAction: settings =>
                {
                    settings.TaskHubName = taskHubName;
                });

            await host.StartAsync();

            string instanceId = $"recreate-purged-{Guid.NewGuid():N}";

            AzureStorageOrchestrationServiceSettings settings = TestHelpers.GetTestAzureStorageOrchestrationServiceSettings(
                enableExtendedSessions: false);
            settings.TaskHubName = taskHubName;
            var azureStorageClient = new AzureStorageClient(settings);
            if (hasPriorMigration)
            {
                await SeedPriorMigrationAsync(azureStorageClient, instanceId, host.MigrationId);
            }

            // Run to completion: create (seq 1) + one completion checkpoint (seq 2).
            TestOrchestrationClient client = await host.StartOrchestrationAsync(typeof(SimpleOrchestration), input: "world", instanceId: instanceId);
            Assert.AreEqual(OrchestrationStatus.Completed, (await client.WaitForCompletionAsync(TimeSpan.FromSeconds(30)))?.OrchestrationStatus);

            // Purge the completed instance: keeps a tombstone row with the sequence number bumped to 3, and deletes all history.
            await client.PurgeInstanceHistory();

            // Recreate under the same instance ID and run to completion: the create carries the purged sequence number
            // forward (3 -> 4), then one completion checkpoint (seq 5).
            TestOrchestrationClient recreatedClient = await host.StartOrchestrationAsync(typeof(SimpleOrchestration), input: "again", instanceId: instanceId);
            Assert.AreEqual(OrchestrationStatus.Completed, (await recreatedClient.WaitForCompletionAsync(TimeSpan.FromSeconds(30)))?.OrchestrationStatus);

            await host.StopAsync();

            // The sequence number carries forward across all five state changes: create (1), complete (2), purge (3),
            // recreate-create (4), recreate-complete (5).
            long? sequenceNumber = await GetInstanceSequenceNumberAsync(azureStorageClient, instanceId, host.MigrationId);
            Assert.AreEqual(5L, sequenceNumber, "The sequence number should carry forward across create, complete, purge, recreate-create, and recreate-complete.");

            // The recreated generation ran to completion, so its history sentinel matches the instance row.
            long? sentinelSequenceNumber = await GetSentinelSequenceNumberAsync(azureStorageClient, instanceId, host.MigrationId);
            Assert.AreEqual(sequenceNumber, sentinelSequenceNumber, "The history sentinel should carry the same sequence number as the instance row.");

            // The instance was enqueued exactly once at each of the five state changes.
            Queue[] modifiedInstancesQueues = GetModifiedInstancesQueues(azureStorageClient, settings);
            List<ModifiedInstanceMessage> enqueued = await DrainModifiedInstancesQueuesAsync(modifiedInstancesQueues);
            Assert.AreEqual(5, enqueued.Count, "The instance should be enqueued once for the create, the completion checkpoint, the purge, the recreate, and the recreate's completion checkpoint.");
            Assert.IsTrue(enqueued.All(message => message.InstanceId == instanceId), "Every enqueued message should be for this instance.");
            CollectionAssert.AreEquivalent(
                new List<long> { 1, 2, 3, 4, 5 },
                enqueued.Select(message => message.SequenceNumber).ToList());
        }

        /// <summary>
        /// Purging a single completed instance while a migration is active must leave the instance row behind (with an
        /// incremented sequence number) rather than deleting it, and record the instance in the modified-instances
        /// queue so the migration process can observe the purge.
        /// </summary>
        [DataTestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task PurgeInstanceDuringMigration_KeepsRowBumpsSequenceNumberAndEnqueuesInstance(bool hasPriorMigration)
        {
            using TestOrchestrationHost host = TestHelpers.GetTestOrchestrationHost(isMigrationActive: true, enableExtendedSessions: false);

            await host.StartAsync();

            TestOrchestrationClient client = await host.StartOrchestrationAsync(typeof(SimpleOrchestration), input: "world");
            OrchestrationState? status = await client.WaitForCompletionAsync(TimeSpan.FromSeconds(30));
            Assert.AreEqual(OrchestrationStatus.Completed, status?.OrchestrationStatus);

            string instanceId = client.InstanceId;

            await host.StopAsync();

            AzureStorageOrchestrationServiceSettings settings = TestHelpers.GetTestAzureStorageOrchestrationServiceSettings(
                enableExtendedSessions: false);
            var azureStorageClient = new AzureStorageClient(settings);

            long? sequenceNumberBeforePurge = await GetInstanceSequenceNumberAsync(azureStorageClient, instanceId);
            Assert.IsNotNull(sequenceNumberBeforePurge, "The completed instance should carry a sequence number while a migration is active.");
            if (hasPriorMigration)
            {
                await SeedPriorMigrationAsync(azureStorageClient, instanceId, host.MigrationId);
                sequenceNumberBeforePurge = null;
            }

            Queue[] modifiedInstancesQueues = GetModifiedInstancesQueues(azureStorageClient, settings);
            await DrainModifiedInstancesQueuesAsync(modifiedInstancesQueues);

            // Act: purge the single instance.
            await client.PurgeInstanceHistory();

            // Assert: the instance row still exists...
            Assert.IsTrue(await InstanceRowExistsAsync(azureStorageClient, instanceId), "Purge should keep the instance row while a migration is active.");

            // ...with its sequence number bumped by one...
            long? sequenceNumberAfterPurge = await GetInstanceSequenceNumberAsync(azureStorageClient, instanceId, host.MigrationId);
            Assert.AreEqual((sequenceNumberBeforePurge ?? 0) + 1, sequenceNumberAfterPurge, "Purge should increment only the current migration's sequence number.");

            // ...and its history (including the sentinel) deleted.
            Assert.IsFalse(await HistoryExistsAsync(azureStorageClient, instanceId), "Purge should delete all history for the instance.");

            // ...and enqueued exactly once.
            List<ModifiedInstanceMessage> enqueued = await DrainModifiedInstancesQueuesAsync(modifiedInstancesQueues);
            Assert.AreEqual(1, enqueued.Count, "Purge should enqueue the instance exactly once.");
            Assert.AreEqual(instanceId, enqueued[0].InstanceId);
            Assert.AreEqual(sequenceNumberAfterPurge, enqueued[0].SequenceNumber);
        }

        /// <summary>
        /// Purging multiple completed instances by filter while a migration is active must, for every matched
        /// instance, leave the instance row behind with an incremented sequence number and record it in the
        /// modified-instances queue. A dedicated task hub isolates this task-hub-wide purge from other instances.
        /// </summary>
        [DataTestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task PurgeByFilterDuringMigration_KeepsRowsBumpsSequenceNumbersAndEnqueuesInstances(bool hasPriorMigration)
        {
            string taskHubName = $"migrpurge{Guid.NewGuid():N}";
            using TestOrchestrationHost host = TestHelpers.GetTestOrchestrationHost(isMigrationActive: true,
                enableExtendedSessions: false,
                modifySettingsAction: settings =>
                {
                    settings.TaskHubName = taskHubName;
                });

            await host.StartAsync();

            DateTime createdTimeFrom = DateTime.UtcNow;

            const int instanceCount = 3;
            var instanceIds = new List<string>();
            for (int i = 0; i < instanceCount; i++)
            {
                TestOrchestrationClient client = await host.StartOrchestrationAsync(typeof(SimpleOrchestration), input: $"world-{i}");
                OrchestrationState? status = await client.WaitForCompletionAsync(TimeSpan.FromSeconds(30));
                Assert.AreEqual(OrchestrationStatus.Completed, status?.OrchestrationStatus);
                instanceIds.Add(client.InstanceId);
            }

            await host.StopAsync();

            AzureStorageOrchestrationServiceSettings settings = TestHelpers.GetTestAzureStorageOrchestrationServiceSettings(
                enableExtendedSessions: false);
            settings.TaskHubName = taskHubName;
            var azureStorageClient = new AzureStorageClient(settings);

            var sequenceNumbersBeforePurge = new Dictionary<string, long?>();
            foreach (string instanceId in instanceIds)
            {
                long? sequenceNumber = await GetInstanceSequenceNumberAsync(azureStorageClient, instanceId);
                Assert.IsNotNull(sequenceNumber, $"The completed instance {instanceId} should carry a sequence number while a migration is active.");
                if (hasPriorMigration)
                {
                    await SeedPriorMigrationAsync(azureStorageClient, instanceId, host.MigrationId);
                    sequenceNumber = null;
                }
                sequenceNumbersBeforePurge[instanceId] = sequenceNumber;
            }

            Queue[] modifiedInstancesQueues = GetModifiedInstancesQueues(azureStorageClient, settings);
            await DrainModifiedInstancesQueuesAsync(modifiedInstancesQueues);

            // Act: purge all completed instances by time range.
            await host.service.PurgeInstanceHistoryAsync(createdTimeFrom, DateTime.UtcNow, new[] { OrchestrationStatus.Completed });

            // Assert: every purged instance's row still exists with its sequence number bumped by one.
            foreach (string instanceId in instanceIds)
            {
                Assert.IsTrue(await InstanceRowExistsAsync(azureStorageClient, instanceId), $"Purge should keep the instance row for {instanceId}.");
                long? sequenceNumberAfterPurge = await GetInstanceSequenceNumberAsync(azureStorageClient, instanceId, host.MigrationId);
                Assert.AreEqual((sequenceNumbersBeforePurge[instanceId] ?? 0) + 1, sequenceNumberAfterPurge, $"Purge should increment only the current migration's sequence number for {instanceId}.");
                Assert.IsFalse(await HistoryExistsAsync(azureStorageClient, instanceId), $"Purge should delete all history for {instanceId}.");
            }

            // ...and every purged instance was enqueued exactly once.
            List<ModifiedInstanceMessage> enqueued = await DrainModifiedInstancesQueuesAsync(modifiedInstancesQueues);
            Assert.AreEqual(instanceCount, enqueued.Count, "Each purged instance should be enqueued exactly once.");
            CollectionAssert.AreEquivalent(instanceIds, enqueued.Select(message => message.InstanceId).ToList());
            foreach (ModifiedInstanceMessage message in enqueued)
            {
                Assert.AreEqual(
                    (sequenceNumbersBeforePurge[message.InstanceId] ?? 0) + 1,
                    message.SequenceNumber);
            }
        }

        static async Task<bool> InstanceRowExistsAsync(AzureStorageClient azureStorageClient, string instanceId)
        {
            Table instanceTable = azureStorageClient.GetTableReference(azureStorageClient.Settings.InstanceTableName);
            string filter = AzureTableQueryFilter.PartitionKeyEquals(instanceId);
            await foreach (TableEntity _ in instanceTable.ExecuteQueryAsync<TableEntity>(filter))
            {
                return true;
            }

            return false;
        }

        static async Task<bool> HistoryExistsAsync(AzureStorageClient azureStorageClient, string instanceId)
        {
            Table historyTable = azureStorageClient.GetTableReference(azureStorageClient.Settings.HistoryTableName);
            string filter = AzureTableQueryFilter.PartitionKeyEquals(instanceId);
            await foreach (TableEntity _ in historyTable.ExecuteQueryAsync<TableEntity>(filter))
            {
                return true;
            }

            return false;
        }

        static async Task<int> GetEpisodeCountAsync(AzureStorageClient azureStorageClient, string instanceId)
        {
            Table historyTable = azureStorageClient.GetTableReference(azureStorageClient.Settings.HistoryTableName);
            string filter = $"{AzureTableQueryFilter.PartitionKeyEquals(instanceId)} and " +
                $"{AzureTableQueryFilter.ColumnEquals(nameof(HistoryEvent.EventType), nameof(EventType.OrchestratorStarted))}";
            int count = 0;
            await foreach (TableEntity _ in historyTable.ExecuteQueryAsync<TableEntity>(filter))
            {
                count++;
            }

            return count;
        }

        static async Task<Guid> SeedPriorMigrationAsync(
            AzureStorageClient azureStorageClient,
            string instanceId,
            Guid currentMigrationId,
            bool seedHistory = true)
        {
            Guid priorMigrationId = Guid.NewGuid();
            Assert.AreNotEqual(currentMigrationId, priorMigrationId);
            string partitionKey = KeySanitation.EscapePartitionKey(instanceId);
            var instance = new TableEntity(partitionKey, string.Empty)
            {
                [SequenceNumberPropertyName] = PriorMigrationSequenceNumber,
                [MigrationIdPropertyName] = priorMigrationId,
            };
            await azureStorageClient.GetTableReference(azureStorageClient.Settings.InstanceTableName)
                .InsertOrMergeEntityAsync(instance);

            if (seedHistory)
            {
                var sentinel = new TableEntity(partitionKey, SentinelRowKey)
                {
                    [SequenceNumberPropertyName] = PriorMigrationSequenceNumber + 1,
                    [MigrationIdPropertyName] = priorMigrationId,
                };
                await azureStorageClient.GetTableReference(azureStorageClient.Settings.HistoryTableName)
                    .InsertOrMergeEntityAsync(sentinel);
            }

            return priorMigrationId;
        }

        static async Task<long?> GetInstanceSequenceNumberAsync(AzureStorageClient azureStorageClient, string instanceId, Guid? expectedMigrationId = null)
        {
            Table instanceTable = azureStorageClient.GetTableReference(azureStorageClient.Settings.InstanceTableName);
            string filter = AzureTableQueryFilter.PartitionKeyEquals(instanceId);
            await foreach (TableEntity entity in instanceTable.ExecuteQueryAsync<TableEntity>(filter))
            {
                if (expectedMigrationId.HasValue)
                {
                    Assert.AreEqual(expectedMigrationId, entity.GetGuid(MigrationIdPropertyName), "The instance sequence should belong to the expected migration.");
                }
                return entity.GetInt64(SequenceNumberPropertyName);
            }

            return null;
        }

        static void AssertHistoryEventTypes(JArray history, params EventType[] expectedEventTypes)
        {
            EventType[] actualEventTypes = history
                .Select(GetHistoryEventType)
                .Where(eventType =>
                    eventType != EventType.OrchestratorStarted &&
                    eventType != EventType.OrchestratorCompleted)
                .ToArray();

            CollectionAssert.AreEqual(
                expectedEventTypes,
                actualEventTypes,
                $"Unexpected history: {string.Join(", ", actualEventTypes)}");
        }

        static EventType GetHistoryEventType(JToken historyEvent)
        {
            JToken? eventType = historyEvent[nameof(HistoryEvent.EventType)];
            Assert.IsNotNull(eventType);
            return eventType.ToObject<EventType>();
        }

        static async Task<long?> GetSentinelSequenceNumberAsync(AzureStorageClient azureStorageClient, string instanceId, Guid? expectedMigrationId = null)
        {
            Table historyTable = azureStorageClient.GetTableReference(azureStorageClient.Settings.HistoryTableName);
            string filter = $"{AzureTableQueryFilter.PartitionKeyEquals(instanceId)} and " +
                $"{AzureTableQueryFilter.ColumnEquals(nameof(ITableEntity.RowKey), SentinelRowKey)}";
            await foreach (TableEntity entity in historyTable.ExecuteQueryAsync<TableEntity>(filter))
            {
                if (expectedMigrationId.HasValue)
                {
                    Assert.AreEqual(expectedMigrationId, entity.GetGuid(MigrationIdPropertyName), "The sentinel sequence should belong to the expected migration.");
                }
                return entity.GetInt64(SequenceNumberPropertyName);
            }

            return null;
        }

        static Queue[] GetModifiedInstancesQueues(AzureStorageClient azureStorageClient, AzureStorageOrchestrationServiceSettings settings)
        {
            return Enumerable.Range(0, settings.PartitionCount)
                .Select(partitionIndex => azureStorageClient.GetQueueReference(
                    AzureStorageOrchestrationService.GetModifiedInstancesQueueName(settings.TaskHubName, partitionIndex)))
                .ToArray();
        }

        static async Task<List<ModifiedInstanceMessage>> DrainModifiedInstancesQueuesAsync(IEnumerable<Queue> queues)
        {
            var drained = new List<ModifiedInstanceMessage>();
            foreach (Queue queue in queues)
            {
                while (true)
                {
                    IReadOnlyCollection<QueueMessage> messages = await queue.GetMessagesAsync(batchSize: 32, visibilityTimeout: TimeSpan.FromMinutes(1));
                    if (messages.Count == 0)
                    {
                        break;
                    }

                    foreach (QueueMessage message in messages)
                    {
                        drained.Add(Utils.DeserializeFromJson<ModifiedInstanceMessage>(message.Body.ToString()));
                        await queue.DeleteMessageAsync(message);
                    }
                }
            }

            return drained;
        }

        static T AssertSingle<T>(IReadOnlyList<T> values, string message)
        {
            Assert.AreEqual(1, values.Count, message);
            return values[0];
        }

        [KnownType(typeof(RewindFailActivity))]
        sealed class RewindFailOrchestration : TaskOrchestration<string, string>
        {
            public static bool ShouldFail = true;

            public override async Task<string> RunTask(OrchestrationContext context, string input)
            {
                string result = await context.ScheduleTask<string>(typeof(RewindFailActivity), input);
                if (ShouldFail)
                {
                    throw new Exception("Simulating a transient, unhandled exception for the rewind migration test.");
                }

                return result;
            }
        }

        sealed class RewindFailOnceOrchestration : TaskOrchestration<string, string>
        {
            public static bool ShouldFail = true;

            public override Task<string> RunTask(OrchestrationContext context, string input)
            {
                if (ShouldFail)
                {
                    throw new InvalidOperationException("Simulating an orchestration failure before rewind.");
                }

                return Task.FromResult(input);
            }
        }

        [KnownType(typeof(RewindFailOnceOrchestration))]
        sealed class FailingRewindParentOrchestration : TaskOrchestration<string, string>
        {
            public override Task<string> RunTask(OrchestrationContext context, string childInstanceId)
            {
                return context.CreateSubOrchestrationInstance<string>(
                    typeof(RewindFailOnceOrchestration),
                    childInstanceId,
                    "child");
            }
        }

        sealed class RewindFailActivity : TaskActivity<string, string>
        {
            protected override string Execute(TaskContext context, string input)
            {
                return $"Hello, {input}!";
            }
        }

        // Never actually runs in the terminate-pending test; it is terminated while still scheduled/pending.
        sealed class PendingOrchestration : TaskOrchestration<string, int>
        {
            public override Task<string> RunTask(OrchestrationContext context, int input)
            {
                return Task.FromResult("done");
            }
        }

        sealed class SimpleOrchestration : TaskOrchestration<string, string>
        {
            public override Task<string> RunTask(OrchestrationContext context, string input)
            {
                return Task.FromResult($"Hello, {input}!");
            }
        }

        sealed class WaitForExternalEventOrchestration : TaskOrchestration<string, string>
        {
            readonly TaskCompletionSource<string> completion = new TaskCompletionSource<string>();

            public override Task<string> RunTask(OrchestrationContext context, string input)
            {
                return this.completion.Task;
            }

            public override void OnEvent(OrchestrationContext context, string name, string input)
            {
                Assert.AreEqual("Complete", name);
                this.completion.TrySetResult(input);
            }
        }

        // Runs across multiple episodes (one checkpoint per episode) by awaiting two sequential activities.
        [KnownType(typeof(RewindFailActivity))]
        sealed class MultiEpisodeOrchestration : TaskOrchestration<string, string>
        {
            public override async Task<string> RunTask(OrchestrationContext context, string input)
            {
                string first = await context.ScheduleTask<string>(typeof(RewindFailActivity), input);
                return await context.ScheduleTask<string>(typeof(RewindFailActivity), first);
            }
        }
    }
}
