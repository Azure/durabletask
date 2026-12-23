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

namespace DurableTask.AzureStorage.Tests
{
    using System;
    using System.Collections.Generic;
    using System.Globalization;
    using System.Linq;
    using System.Threading;
    using System.Threading.Tasks;
    using Azure;
    using Azure.Data.Tables;
    using DurableTask.AzureStorage.Monitoring;
    using DurableTask.AzureStorage.Storage;
    using DurableTask.AzureStorage.Tracking;
    using DurableTask.Core;
    using DurableTask.Core.History;
    using DurableTask.Core.Tracking;
    using Microsoft.VisualStudio.TestTools.UnitTesting;
    using Moq;

    [TestClass]
    public class AzureTableTrackingStoreTest
    {
        const string InstanceId = "instance";
        readonly HistoryReadPolicy historyReadPolicy = new HistoryReadPolicy();
        AzureTableTrackingStore historyStore;

        [TestMethod]
        public async Task QueryStatus_WithContinuationToken_NoInputToken()
        {
            const string TableName = "MockTable";
            const string ConnectionString = "UseDevelopmentStorage=true";

            using var tokenSource = new CancellationTokenSource();

            var settings = new AzureStorageOrchestrationServiceSettings
            {
                StorageAccountClientProvider = new StorageAccountClientProvider(ConnectionString),
            };

            var azureStorageClient = new AzureStorageClient(settings);
            var tableServiceClient = new Mock<TableServiceClient>(MockBehavior.Strict, ConnectionString);
            var tableClient = new Mock<TableClient>(MockBehavior.Strict, ConnectionString, TableName);
            tableClient.Setup(t => t.Name).Returns(TableName);
            tableServiceClient.Setup(t => t.GetTableClient(TableName)).Returns(tableClient.Object);

            var table = new Table(azureStorageClient, tableServiceClient.Object, TableName);
            var stats = new AzureStorageOrchestrationServiceStats();
            var trackingStore = new AzureTableTrackingStore(stats, table);

            DateTime expectedCreatedDateFrom = DateTime.UtcNow;
            DateTime expectedCreatedDateTo = expectedCreatedDateFrom.AddHours(1);
            var inputState = new List<OrchestrationStatus>
            {
                OrchestrationStatus.Running,
                OrchestrationStatus.Completed,
                OrchestrationStatus.Failed,
            };
            var expected = new List<OrchestrationInstanceStatus>
            {
                new OrchestrationInstanceStatus
                {
                    PartitionKey = "child",
                    ParentInstanceId = "parent",
                    Name = "foo",
                    RuntimeStatus = "Running"
                },
                new OrchestrationInstanceStatus
                {
                    PartitionKey = "top-level",
                    ParentInstanceId = "",
                    Name = "bar",
                    RuntimeStatus = "Completed"
                },
                new OrchestrationInstanceStatus
                {
                    PartitionKey = "legacy",
                    Name = "baz",
                    RuntimeStatus = "Failed"
                }
            };

            string expectedFilter = string.Format(
                CultureInfo.InvariantCulture,
                "({0} ge datetime'{1:O}') and ({0} le datetime'{2:O}') and ({3} eq '{4:G}' or {3} eq '{5:G}' or {3} eq '{6:G}')",
                nameof(OrchestrationInstanceStatus.CreatedTime),
                expectedCreatedDateFrom,
                expectedCreatedDateTo,
                nameof(OrchestrationInstanceStatus.RuntimeStatus),
                OrchestrationStatus.Running,
                OrchestrationStatus.Completed,
                OrchestrationStatus.Failed);

            tableClient
                .Setup(t => t.QueryAsync<OrchestrationInstanceStatus>(expectedFilter, null, null, tokenSource.Token))
                .Returns(AsyncPageable<OrchestrationInstanceStatus>.FromPages(
                    new[]
                    {
                        Page<OrchestrationInstanceStatus>.FromValues(expected, null, new Mock<Response>().Object)
                    }));

            // .ExecuteQueryAsync<OrchestrationInstanceStatus>(filter, select, cancellationToken)
            var actual = await trackingStore
                .GetStateAsync(expectedCreatedDateFrom, expectedCreatedDateTo, inputState, tokenSource.Token)
                .ToListAsync();

            Assert.AreEqual(expected.Count, actual.Count);
            for (int i = 0; i < expected.Count; i++)
            {
                Assert.AreEqual(expected[i].Name, actual[i].Name);
                Assert.AreEqual(Enum.Parse(typeof(OrchestrationStatus), expected[i].RuntimeStatus), actual[i].OrchestrationStatus);
            }

            // Child rows resolve to their parent; rows written for a top-level orchestration store an
            // empty value to clear any stale parent, and legacy rows omit the property entirely. The
            // latter two must both surface as a null ParentInstance.
            Assert.AreEqual("parent", actual[0].ParentInstance.OrchestrationInstance.InstanceId);
            Assert.IsNull(actual[1].ParentInstance);
            Assert.IsNull(actual[2].ParentInstance);
        }

        [TestMethod]
        public async Task InstanceStoreBackedTrackingStore_PersistsParentOnCreation()
        {
            const string ParentInstanceId = "parent";
            OrchestrationStateInstanceEntity writtenState = null;
            var instanceStore = new Mock<IOrchestrationServiceInstanceStore>(MockBehavior.Strict);
            instanceStore
                .Setup(store => store.WriteEntitiesAsync(It.IsAny<IEnumerable<InstanceEntityBase>>()))
                .Callback<IEnumerable<InstanceEntityBase>>(entities => writtenState = entities.Single() as OrchestrationStateInstanceEntity)
                .ReturnsAsync(new object());

            var trackingStore = new InstanceStoreBackedTrackingStore(instanceStore.Object);
            var startedEvent = new ExecutionStartedEvent(0, null)
            {
                Name = "child",
                OrchestrationInstance = new OrchestrationInstance
                {
                    InstanceId = "child",
                    ExecutionId = "execution",
                },
                ParentInstance = new ParentInstance
                {
                    OrchestrationInstance = new OrchestrationInstance
                    {
                        InstanceId = ParentInstanceId,
                        ExecutionId = "parent-execution",
                    },
                },
            };

            bool created = await trackingStore.SetNewExecutionAsync(startedEvent, null, null, sequenceNumber: 0);

            Assert.IsTrue(created);
            Assert.IsNotNull(writtenState);
            Assert.AreSame(startedEvent.ParentInstance, writtenState.State.ParentInstance);
            Assert.AreEqual(ParentInstanceId, writtenState.State.ParentInstance.OrchestrationInstance.InstanceId);
        }

        [TestMethod]
        public async Task ActivityResultCommittedBetweenPagesSurvivesNextCheckpoint()
        {
            // 1. Schedule an activity while rows from the old execution remain.
            await this.CreateHistoryStoreAsync();
            OrchestrationHistory previous = await this.StartLongExecutionAsync();
            await this.StartExecutionAsync(previous, "current", new TaskScheduledEvent(0) { Name = "Activity" });
            OrchestrationHistory worker = await this.historyStore.GetHistoryEventsAsync(InstanceId, "current");

            // 2. Save the activity result between pages.
            this.historyReadPolicy.AfterPage = page => page == 1
                ? this.AppendAsync(worker, new TaskCompletedEvent(-1, 0, "result"))
                : Task.CompletedTask;
            OrchestrationHistory reader = await this.historyStore.GetHistoryEventsAsync(InstanceId, expectedExecutionId: null);

            // 3. Add an external event using the history just read.
            await this.AppendAsync(reader, new EventRaisedEvent(-1, "input") { Name = "Event" });

            // 4. Verify that both events were saved.
            OrchestrationHistory stored = await this.historyStore.GetHistoryEventsAsync(InstanceId, "current");
            CollectionAssert.AreEqual(
                new[] { EventType.ExecutionStarted, EventType.TaskScheduled, EventType.TaskCompleted, EventType.EventRaised },
                stored.Events.Select(e => e.EventType).ToArray());
            Assert.AreEqual("result", ((TaskCompletedEvent)stored.Events[2]).Result);
        }

        [DataTestMethod]
        [DataRow(1)] // During the first read.
        [DataRow(2)] // During the read after we get the sentinel.
        public async Task ContinueAsNewBetweenPagesReturnsNewExecution(int changeAfterPage)
        {
            // 1. Create a history that spans multiple pages.
            await this.CreateHistoryStoreAsync();
            OrchestrationHistory previous = await this.StartLongExecutionAsync();

            // 2. Start a new execution between pages.
            this.historyReadPolicy.AfterPage = page => page == changeAfterPage
                ? this.StartExecutionAsync(previous, "current")
                : Task.CompletedTask;

            // 3. Verify that only the new execution is returned.
            OrchestrationHistory reader = await this.historyStore.GetHistoryEventsAsync(InstanceId, expectedExecutionId: null);
            Assert.AreEqual(1, reader.Events.Count);
            Assert.AreEqual("current", ((ExecutionStartedEvent)reader.Events[0]).OrchestrationInstance.ExecutionId);
            Assert.AreEqual(0, (await this.historyStore.GetHistoryEventsAsync(InstanceId, "previous")).Events.Count);
        }

        [DataTestMethod]
        [DataRow(1, 2)] // The first sentinel belongs to the new execution.
        [DataRow(2, 4)] // The sentinel changes during the reread.
        public async Task MismatchedExecutionStopsAtSentinel(int changeAfterPage, int expectedRequests)
        {
            // 1. Create a history that spans multiple pages.
            await this.CreateHistoryStoreAsync();
            OrchestrationHistory previous = await this.StartLongExecutionAsync();

            // 2. Change executions while reading the old history.
            this.historyReadPolicy.AfterPage = page => page == changeAfterPage
                ? this.StartExecutionAsync(previous, "current")
                : Task.CompletedTask;
            int before = this.historyReadPolicy.ReadCount;
            OrchestrationHistory history = await this.historyStore.GetHistoryEventsAsync(InstanceId, "previous");

            // 3. Stop at the mismatch and keep the current checkpoint details.
            Assert.AreEqual(expectedRequests, this.historyReadPolicy.ReadCount - before);
            Assert.AreEqual(0, history.Events.Count);
            OrchestrationHistory current = await this.historyStore.GetHistoryEventsAsync(InstanceId, "current");
            Assert.AreEqual(current.ETag, history.ETag);
            Assert.AreNotEqual(DateTime.MinValue, history.LastCheckpointTime);
            Assert.AreEqual(current.LastCheckpointTime, history.LastCheckpointTime);
        }

        [DataTestMethod]
        [DataRow(true)]
        [DataRow(false)]
        public async Task PagedExecutionChangeKeepsOnlyTheCurrentMigrationSequence(bool sameMigration)
        {
            // 1. Start reading a long execution during migration.
            AzureStorageClient client = await this.CreateHistoryStoreAsync();
            OrchestrationHistory previous = await this.StartLongExecutionAsync();
            Guid migrationId = Guid.NewGuid();
            var reader = new AzureTableTrackingStore(
                client,
                new MessageManager(client.Settings, client, client.Settings.TaskHubName + "-largemessages"),
                migrationId);

            // 2. Change executions after the first page and mark the new checkpoint.
            this.historyReadPolicy.AfterPage = async page =>
            {
                if (page == 1)
                {
                    await this.StartExecutionAsync(previous, "current");
                    await this.historyStore.HistoryTable.MergeEntityAsync(
                        new TableEntity(InstanceId, "sentinel")
                        {
                            ["MigrationId"] = sameMigration ? migrationId : Guid.NewGuid(),
                            ["SequenceNumber"] = 7L,
                        },
                        ETag.All);
                }
            };

            // 3. The old execution has no events, but the checkpoint details must match.
            OrchestrationHistory old = await reader.GetHistoryEventsAsync(InstanceId, "previous");
            OrchestrationHistory current = await reader.GetHistoryEventsAsync(InstanceId, "current");
            Assert.AreEqual(0, old.Events.Count);
            Assert.AreEqual(current.ETag, old.ETag);
            Assert.AreEqual(sameMigration ? (long?)7 : null, current.SequenceNumber);
            Assert.AreEqual(current.SequenceNumber, old.SequenceNumber);
        }

        [TestMethod]
        public async Task RepeatedChangesToSameExecutionStopTheRead()
        {
            // 1. Create a history that spans multiple pages.
            await this.CreateHistoryStoreAsync();
            await this.StartLongExecutionAsync();

            // 2. Update the sentinel on every read attempt.
            this.historyReadPolicy.AfterPage = page => this.historyStore.HistoryTable.MergeEntityAsync(
                new TableEntity(InstanceId, "sentinel") { ["Update"] = page },
                ETag.All);

            // 3. Verify that the reader stops with a 412.
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            var error = await Assert.ThrowsExceptionAsync<DurableTaskStorageException>(
                () => this.historyStore.GetHistoryEventsAsync(InstanceId, "previous", timeout.Token));
            Assert.AreEqual(412, error.HttpStatusCode);
        }

        [TestMethod]
        public async Task SinglePageHistoryNeedsOneRequest()
        {
            // 1. Create a history that fits on one page.
            await this.CreateHistoryStoreAsync();
            OrchestrationHistory empty = await this.historyStore.GetHistoryEventsAsync(InstanceId, expectedExecutionId: null);
            await this.StartExecutionAsync(empty, "current");

            // 2. Count requests during the history read.
            int before = this.historyReadPolicy.ReadCount;
            OrchestrationHistory history = await this.historyStore.GetHistoryEventsAsync(InstanceId, expectedExecutionId: null);

            // 3. Check that one request returned the event and ETag.
            Assert.AreEqual(1, this.historyReadPolicy.ReadCount - before);
            Assert.AreEqual(1, history.Events.Count);
            Assert.IsNotNull(history.ETag);
        }

        async Task<AzureStorageClient> CreateHistoryStoreAsync()
        {
            var settings = TestHelpers.GetTestAzureStorageOrchestrationServiceSettings(enableExtendedSessions: false);
            settings.TaskHubName = "paging" + Guid.NewGuid().ToString("N").Substring(0, 12);
            settings.StorageAccountClientProvider = this.historyReadPolicy.CreateClientProvider();

            var client = new AzureStorageClient(settings);
            this.historyStore = new AzureTableTrackingStore(client, new MessageManager(settings, client, settings.TaskHubName + "-largemessages"));
            await this.historyStore.CreateAsync();
            return client;
        }

        [TestCleanup]
        public Task DeleteHistoryStoreAsync() => this.historyStore?.DeleteAsync() ?? Task.CompletedTask;

        async Task<OrchestrationHistory> StartLongExecutionAsync()
        {
            OrchestrationHistory empty = await this.historyStore.GetHistoryEventsAsync(InstanceId, expectedExecutionId: null);
            var events = Enumerable.Range(0, 5).Select(_ => new EventRaisedEvent(-1, "input") { Name = "Event" });
            await this.StartExecutionAsync(empty, "previous", events.ToArray());
            return await this.historyStore.GetHistoryEventsAsync(InstanceId, "previous");
        }

        Task StartExecutionAsync(OrchestrationHistory history, string executionId, params HistoryEvent[] events)
        {
            var state = new OrchestrationRuntimeState();
            state.AddEvent(new ExecutionStartedEvent(-1, null)
            {
                Name = "Orchestration",
                OrchestrationInstance = new OrchestrationInstance { InstanceId = InstanceId, ExecutionId = executionId },
            });
            foreach (HistoryEvent e in events)
            {
                state.AddEvent(e);
            }

            return this.CommitAsync(history, state);
        }

        Task AppendAsync(OrchestrationHistory history, HistoryEvent newEvent)
        {
            var state = new OrchestrationRuntimeState(history.Events);
            state.AddEvent(newEvent);
            return this.CommitAsync(history, state);
        }

        Task CommitAsync(OrchestrationHistory history, OrchestrationRuntimeState state)
        {
            return this.historyStore.UpdateStateAsync(
                state,
                state,
                InstanceId,
                state.OrchestrationInstance.ExecutionId,
                new OrchestrationConcurrencyTags { HistoryETag = history.ETag, SequenceNumber = history.SequenceNumber },
                history.TrackingStoreContext);
        }
    }
}
