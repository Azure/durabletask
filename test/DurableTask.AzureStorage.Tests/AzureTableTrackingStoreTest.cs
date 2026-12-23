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
    using Azure.Core;
    using Azure.Core.Pipeline;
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

            bool created = await trackingStore.SetNewExecutionAsync(startedEvent, null, null);

            Assert.IsTrue(created);
            Assert.IsNotNull(writtenState);
            Assert.AreSame(startedEvent.ParentInstance, writtenState.State.ParentInstance);
            Assert.AreEqual(ParentInstanceId, writtenState.State.ParentInstance.OrchestrationInstance.InstanceId);
        }

        [TestMethod]
        public async Task ActivityResultCommittedBetweenPagesSurvivesNextCheckpoint()
        {
            await this.CreateHistoryStoreAsync();

            // ContinueAsNew leaves rows from the longer execution in the table.
            OrchestrationHistory previous = await this.StartLongExecutionAsync();
            await this.StartExecutionAsync(previous, "current", new TaskScheduledEvent(0) { Name = "Activity" });
            OrchestrationHistory worker = await this.historyStore.GetHistoryEventsAsync(InstanceId, "current");

            this.historyReadPolicy.AfterPage = page => page == 1
                ? this.AppendAsync(worker, new TaskCompletedEvent(-1, 0, "result"))
                : Task.CompletedTask;
            OrchestrationHistory reader = await this.historyStore.GetHistoryEventsAsync(InstanceId, expectedExecutionId: null);
            await this.AppendAsync(reader, new EventRaisedEvent(-1, "input") { Name = "Event" });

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
            await this.CreateHistoryStoreAsync();
            OrchestrationHistory previous = await this.StartLongExecutionAsync();
            this.historyReadPolicy.AfterPage = page => page == changeAfterPage
                ? this.StartExecutionAsync(previous, "current")
                : Task.CompletedTask;

            OrchestrationHistory reader = await this.historyStore.GetHistoryEventsAsync(InstanceId, expectedExecutionId: null);
            Assert.AreEqual(1, reader.Events.Count);
            Assert.AreEqual("current", ((ExecutionStartedEvent)reader.Events[0]).OrchestrationInstance.ExecutionId);
            Assert.AreEqual(0, (await this.historyStore.GetHistoryEventsAsync(InstanceId, "previous")).Events.Count);
        }

        [TestMethod]
        public async Task ContinueAsNewBetweenPagesDoesNotRetargetAnExplicitExecution()
        {
            await this.CreateHistoryStoreAsync();
            OrchestrationHistory previous = await this.StartLongExecutionAsync();
            this.historyReadPolicy.AfterPage = page => page == 2
                ? this.StartExecutionAsync(previous, "current")
                : Task.CompletedTask;

            OrchestrationHistory reader = await this.historyStore.GetHistoryEventsAsync(InstanceId, "previous");
            Assert.AreEqual(0, reader.Events.Count);
        }

        [DataTestMethod]
        [DataRow(null)]
        [DataRow("previous")]
        public async Task ConcurrentCheckpointFailsTheStaleWriteOnly(string expectedExecutionId)
        {
            await this.CreateHistoryStoreAsync();
            OrchestrationHistory original = await this.StartLongExecutionAsync();

            // Commit after the reader has fetched the sentinel and the first page again.
            this.historyReadPolicy.AfterPage = page => page == 2
                ? this.AppendAsync(original, new EventRaisedEvent(-1, "new") { Name = "Event" })
                : Task.CompletedTask;

            OrchestrationHistory reader = await this.historyStore.GetHistoryEventsAsync(InstanceId, expectedExecutionId);
            Assert.AreEqual(original.ETag, reader.ETag);
            Assert.AreEqual(original.LastCheckpointTime, reader.LastCheckpointTime);

            var error = await Assert.ThrowsExceptionAsync<DurableTaskStorageException>(
                () => this.AppendAsync(reader, new EventRaisedEvent(-1, "stale") { Name = "Event" }));
            Assert.AreEqual(412, error.HttpStatusCode);

            OrchestrationHistory stored = await this.historyStore.GetHistoryEventsAsync(InstanceId, "previous");
            Assert.AreEqual("new", ((EventRaisedEvent)stored.Events.Last()).Input);
        }

        [TestMethod]
        public async Task SinglePageHistoryNeedsOneRequest()
        {
            await this.CreateHistoryStoreAsync();
            OrchestrationHistory empty = await this.historyStore.GetHistoryEventsAsync(InstanceId, expectedExecutionId: null);
            await this.StartExecutionAsync(empty, "current");

            int before = this.historyReadPolicy.ReadCount;
            OrchestrationHistory history = await this.historyStore.GetHistoryEventsAsync(InstanceId, expectedExecutionId: null);
            Assert.AreEqual(1, this.historyReadPolicy.ReadCount - before);
            Assert.AreEqual(1, history.Events.Count);
            Assert.IsNotNull(history.ETag);
        }

        async Task CreateHistoryStoreAsync()
        {
            var options = new TableClientOptions();
            options.AddPolicy(this.historyReadPolicy, HttpPipelinePosition.PerCall);
            var settings = TestHelpers.GetTestAzureStorageOrchestrationServiceSettings(enableExtendedSessions: false);
            settings.TaskHubName = "paging" + Guid.NewGuid().ToString("N").Substring(0, 12);
            var defaults = settings.StorageAccountClientProvider;
            settings.StorageAccountClientProvider = new StorageAccountClientProvider(
                defaults.Blob,
                defaults.Queue,
                StorageServiceClientProvider.ForTable(TestHelpers.GetTestStorageAccountConnectionString(), options));

            var client = new AzureStorageClient(settings);
            this.historyStore = new AzureTableTrackingStore(client, new MessageManager(settings, client, settings.TaskHubName + "-largemessages"));
            await this.historyStore.CreateAsync();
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
                new OrchestrationETags { HistoryETag = history.ETag },
                history.TrackingStoreContext);
        }

        sealed class HistoryReadPolicy : HttpPipelinePolicy
        {
            int pageNumber;

            public int ReadCount { get; private set; }

            public Func<int, Task> AfterPage { get; set; }

            public override void Process(HttpMessage message, ReadOnlyMemory<HttpPipelinePolicy> pipeline)
                => ProcessNext(message, pipeline);

            public override async ValueTask ProcessAsync(HttpMessage message, ReadOnlyMemory<HttpPipelinePolicy> pipeline)
            {
                if (message.Request.Method == RequestMethod.Get)
                {
                    // Keep pages small so a few events are enough to trigger paging.
                    message.Request.Uri.AppendQuery("$top", "4");
                    this.ReadCount++;
                }

                await ProcessNextAsync(message, pipeline);

                if (this.AfterPage != null && message.Response.Headers.Contains("x-ms-continuation-NextRowKey"))
                {
                    await this.AfterPage(++this.pageNumber);
                }
            }
        }
    }
}
