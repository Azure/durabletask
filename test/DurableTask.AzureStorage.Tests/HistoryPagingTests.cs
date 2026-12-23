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
    using System.Linq;
    using System.Threading;
    using System.Threading.Tasks;
    using Azure.Core;
    using Azure.Core.Pipeline;
    using Azure.Data.Tables;
    using DurableTask.AzureStorage.Storage;
    using DurableTask.AzureStorage.Tracking;
    using DurableTask.Core;
    using DurableTask.Core.History;
    using Microsoft.VisualStudio.TestTools.UnitTesting;

    [TestClass]
    public class HistoryPagingTests
    {
        const string InstanceId = "instance";
        readonly HistoryReadPolicy policy = new HistoryReadPolicy();
        AzureTableTrackingStore store;

        [TestInitialize]
        public async Task Initialize()
        {
            var options = new TableClientOptions();
            options.AddPolicy(this.policy, HttpPipelinePosition.PerCall);
            var settings = TestHelpers.GetTestAzureStorageOrchestrationServiceSettings(enableExtendedSessions: false);
            settings.TaskHubName = "paging" + Guid.NewGuid().ToString("N").Substring(0, 12);
            var defaults = settings.StorageAccountClientProvider;
            settings.StorageAccountClientProvider = new StorageAccountClientProvider(
                defaults.Blob,
                defaults.Queue,
                StorageServiceClientProvider.ForTable(TestHelpers.GetTestStorageAccountConnectionString(), options));

            var client = new AzureStorageClient(settings);
            this.store = new AzureTableTrackingStore(client, new MessageManager(settings, client, settings.TaskHubName + "-largemessages"));
            await this.store.CreateAsync();
        }

        [TestCleanup]
        public Task Cleanup() => this.store.DeleteAsync();

        [TestMethod]
        public async Task ActivityResultCommittedBetweenPagesSurvivesNextCheckpoint()
        {
            // ContinueAsNew leaves rows from the longer execution in the table.
            OrchestrationHistory previous = await this.StartLongExecutionAsync();
            await this.StartExecutionAsync(previous, "current", new TaskScheduledEvent(0) { Name = "Activity" });
            OrchestrationHistory worker = await this.store.GetHistoryEventsAsync(InstanceId, "current");

            this.policy.AfterPage = page => page == 1
                ? this.AppendAsync(worker, new TaskCompletedEvent(-1, 0, "result"))
                : Task.CompletedTask;
            OrchestrationHistory reader = await this.store.GetHistoryEventsAsync(InstanceId, expectedExecutionId: null);
            await this.AppendAsync(reader, new EventRaisedEvent(-1, "input") { Name = "Event" });

            OrchestrationHistory stored = await this.store.GetHistoryEventsAsync(InstanceId, "current");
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
            OrchestrationHistory previous = await this.StartLongExecutionAsync();
            this.policy.AfterPage = page => page == changeAfterPage
                ? this.StartExecutionAsync(previous, "current")
                : Task.CompletedTask;

            OrchestrationHistory reader = await this.store.GetHistoryEventsAsync(InstanceId, expectedExecutionId: null);
            Assert.AreEqual(1, reader.Events.Count);
            Assert.AreEqual("current", ((ExecutionStartedEvent)reader.Events[0]).OrchestrationInstance.ExecutionId);
            Assert.AreEqual(0, (await this.store.GetHistoryEventsAsync(InstanceId, "previous")).Events.Count);
        }

        [TestMethod]
        public async Task RepeatedChangesToSameExecutionStopTheRead()
        {
            await this.StartLongExecutionAsync();
            this.policy.AfterPage = page => this.store.HistoryTable.MergeEntityAsync(
                new TableEntity(InstanceId, "sentinel") { ["Update"] = page },
                Azure.ETag.All);

            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            var error = await Assert.ThrowsExceptionAsync<DurableTaskStorageException>(
                () => this.store.GetHistoryEventsAsync(InstanceId, "previous", timeout.Token));
            Assert.AreEqual(412, error.HttpStatusCode);
        }

        [TestMethod]
        public async Task SinglePageHistoryNeedsOneRequest()
        {
            OrchestrationHistory empty = await this.store.GetHistoryEventsAsync(InstanceId, expectedExecutionId: null);
            await this.StartExecutionAsync(empty, "current");

            int before = this.policy.ReadCount;
            OrchestrationHistory history = await this.store.GetHistoryEventsAsync(InstanceId, expectedExecutionId: null);
            Assert.AreEqual(1, this.policy.ReadCount - before);
            Assert.AreEqual(1, history.Events.Count);
            Assert.IsNotNull(history.ETag);
        }

        async Task<OrchestrationHistory> StartLongExecutionAsync()
        {
            OrchestrationHistory empty = await this.store.GetHistoryEventsAsync(InstanceId, expectedExecutionId: null);
            var events = Enumerable.Range(0, 5).Select(_ => new EventRaisedEvent(-1, "input") { Name = "Event" });
            await this.StartExecutionAsync(empty, "previous", events.ToArray());
            return await this.store.GetHistoryEventsAsync(InstanceId, "previous");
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
            return this.store.UpdateStateAsync(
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
