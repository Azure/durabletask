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

namespace DurableTask.ServiceBus.Tests
{
    using System;
    using System.Collections.Concurrent;
    using System.Collections.Generic;
    using System.Linq;
    using System.Reflection;
    using System.Text;
    using System.Threading;
    using System.Threading.Tasks;
    using Azure.Messaging.ServiceBus;
    using DurableTask.Core;
    using DurableTask.Core.History;
    using DurableTask.ServiceBus.Settings;
    using Microsoft.VisualStudio.TestTools.UnitTesting;
    using AbstractionMessageSender = DurableTask.ServiceBus.Common.Abstraction.MessageSender;

    /// <summary>
    /// Broker-backed checks that <see cref="ServiceBusOrchestrationService.CompleteTaskOrchestrationWorkItemAsync"/> stays atomic
    /// when the outbound messages are split into several batches. Requires a Service Bus namespace.
    /// </summary>
    [TestClass]
    public class CompleteWorkItemRollbackTests
    {
        const string ActivityName = "RollbackTestActivity";
        const string CommittedInput = "committed-activity-input";
        const string RolledBackMarker = "rolled-back-activity-input-";

        // Each outbound message is about 20 KB and the batches are limited to 32 KB, so every batch holds one message.
        const int OutboundPaddingLength = 20 * 1024;
        const long MaxBatchSizeInBytes = 32 * 1024;
        const int RolledBackMessageCount = 3;

        const int PeekPageSize = 10;

        static readonly TimeSpan ReceiveTimeout = TimeSpan.FromSeconds(30);

        string hubName;
        ServiceBusOrchestrationService service;

        [TestInitialize]
        public async Task TestInitialize()
        {
            // A hub of its own, so that runs in parallel (e.g. one per target framework) do not recreate, delete or consume each other's queues.
            this.hubName = "rollback-" + Guid.NewGuid().ToString("N");

            // No instance store, so the only entities are the orchestrator and worker queues, and no dispatcher consumes them.
            this.service = TestHelpers.CreateOrchestrationServiceWithoutStores(this.hubName, new ServiceBusOrchestrationServiceSettings());
            await this.service.CreateAsync(true);
            await this.service.StartAsync();
        }

        [TestCleanup]
        public async Task TestCleanup()
        {
            if (this.service == null)
            {
                return;
            }

            await this.service.StopAsync(true);
            await this.service.DeleteAsync(true);
        }

        [TestMethod]
        public async Task FailedSendAfterAcceptedBatchRollsBackTheWholeCompletion()
        {
            string instanceId = "rollback-" + Guid.NewGuid().ToString("N");
            OrchestrationInstance instance = await TestHelpers.CreateOrchestrationInstanceAsync(
                this.service, "RollbackTestOrchestration", string.Empty, instanceId, null, false, true);

            // First work item: commit a state with one scheduled activity, so that the session has a prior state to keep.
            TaskOrchestrationWorkItem first = await this.LockNextWorkItemAsync(instanceId);
            OrchestrationRuntimeState committedState = first.OrchestrationRuntimeState;
            committedState.AddEvent(new OrchestratorStartedEvent(-1));
            foreach (TaskMessage message in first.NewMessages)
            {
                committedState.AddEvent(message.Event);
            }

            committedState.AddEvent(new TaskScheduledEvent(0, ActivityName, null, CommittedInput));
            committedState.AddEvent(new OrchestratorCompletedEvent(-1));
            await this.service.CompleteTaskOrchestrationWorkItemAsync(
                first,
                committedState,
                new List<TaskMessage> { CreateActivityMessage(instance, 0, CommittedInput) },
                null,
                null,
                null,
                null);
            await this.service.ReleaseTaskOrchestrationWorkItemAsync(first);
            List<string> committedHistory = DescribeHistory(committedState);

            string eventInput = "trigger-" + Guid.NewGuid().ToString("N");
            await this.service.SendTaskOrchestrationMessageAsync(new TaskMessage
            {
                OrchestrationInstance = instance,
                Event = new EventRaisedEvent(-1, eventInput) { Name = "Trigger" },
            });

            // Second work item: schedule more activities than fit in one batch, and fail the second batch
            // after the broker has accepted the first one in the same transaction.
            TaskOrchestrationWorkItem second = await this.LockNextWorkItemAsync(instanceId);
            CollectionAssert.AreEqual(committedHistory, DescribeHistory(second.OrchestrationRuntimeState), "The committed state was not loaded.");

            OrchestrationRuntimeState newState = second.OrchestrationRuntimeState;
            newState.AddEvent(new OrchestratorStartedEvent(-1));
            foreach (TaskMessage message in second.NewMessages)
            {
                newState.AddEvent(message.Event);
            }

            var outboundMessages = new List<TaskMessage>();
            for (int i = 1; i <= RolledBackMessageCount; i++)
            {
                string input = RolledBackMarker + i + "-" + TestHelpers.GenerateRandomString(OutboundPaddingLength);
                newState.AddEvent(new TaskScheduledEvent(i, ActivityName, null, input));
                outboundMessages.Add(CreateActivityMessage(instance, i, input));
            }

            newState.AddEvent(new OrchestratorCompletedEvent(-1));

            FailAfterFirstBatchSender failingSender = FailAfterFirstBatchSender.InstallOnWorkerSender(this.service);
            InvalidOperationException exception = await TestHelpers.ThrowsAsync<InvalidOperationException>(
                () => this.service.CompleteTaskOrchestrationWorkItemAsync(second, newState, outboundMessages, null, null, null, null),
                "The completion should fail when a later batch fails.");

            Assert.AreSame(failingSender.Failure, exception, "The completion failed for a reason other than the injected failure.");
            Assert.AreEqual(1, failingSender.BatchesAccepted, "The broker should have accepted exactly one batch before the injected failure.");

            // Same handling as the dispatcher when a completion fails.
            await this.service.AbandonTaskOrchestrationWorkItemAsync(second);

            // No outbound message of the failed completion is visible; only the committed one is in the worker queue.
            List<string> workerBodies = await this.PeekAllWorkerQueueBodiesAsync();
            Assert.AreEqual(1, workerBodies.Count, "Only the message of the committed completion should be in the worker queue.");
            StringAssert.Contains(workerBodies[0], CommittedInput);
            Assert.IsFalse(
                workerBodies.Any(body => body.Contains(RolledBackMarker)),
                "A message sent in the rolled back transaction is visible in the worker queue.");

            // The input is redelivered with the committed state.
            TaskOrchestrationWorkItem redelivered = await this.LockNextWorkItemAsync(instanceId);
            try
            {
                CollectionAssert.AreEqual(committedHistory, DescribeHistory(redelivered.OrchestrationRuntimeState), "The session state was changed by the rolled back transaction.");

                Assert.AreEqual(1, redelivered.NewMessages.Count, "The input message was not redelivered.");
                var raisedEvent = redelivered.NewMessages[0].Event as EventRaisedEvent;
                Assert.IsNotNull(raisedEvent, "The redelivered message is not the raised event.");
                Assert.AreEqual(eventInput, raisedEvent.Input);
                CollectionAssert.AreEqual(new[] { 2 }, this.GetDeliveryCounts(instanceId), "The input message should be delivered a second time.");
            }
            finally
            {
                await this.service.AbandonTaskOrchestrationWorkItemAsync(redelivered);
            }
        }

        async Task<TaskOrchestrationWorkItem> LockNextWorkItemAsync(string instanceId)
        {
            TaskOrchestrationWorkItem workItem = await this.service.LockNextTaskOrchestrationWorkItemAsync(ReceiveTimeout, CancellationToken.None);
            Assert.IsNotNull(workItem, $"No work item was received within {ReceiveTimeout}.");
            Assert.AreEqual(instanceId, workItem.InstanceId);
            return workItem;
        }

        List<int> GetDeliveryCounts(string instanceId)
        {
            FieldInfo field = typeof(ServiceBusOrchestrationService).GetField("orchestrationSessions", BindingFlags.Instance | BindingFlags.NonPublic);
            Assert.IsNotNull(field, "Field 'orchestrationSessions' was not found.");
            var sessions = (ConcurrentDictionary<string, ServiceBusOrchestrationSession>)field.GetValue(this.service);
            return sessions[instanceId].LockTokens.Values.Select(m => m.SystemProperties.DeliveryCount).ToList();
        }

        static TaskMessage CreateActivityMessage(OrchestrationInstance instance, int eventId, string input)
        {
            return new TaskMessage
            {
                OrchestrationInstance = instance,
                Event = new TaskScheduledEvent(eventId, ActivityName, null, input),
            };
        }

        static List<string> DescribeHistory(OrchestrationRuntimeState state)
        {
            return state.Events
                .Select(e => $"{e.EventType}:{e.EventId}:{(e as TaskScheduledEvent)?.Input}:{(e as EventRaisedEvent)?.Input}")
                .ToList();
        }

        async Task<List<string>> PeekAllWorkerQueueBodiesAsync()
        {
            ServiceBusClient client = TestHelpers.CreateServiceBusClient();
            try
            {
                ServiceBusReceiver receiver = client.CreateReceiver(TestHelpers.GetWorkerEntityName(this.hubName));
                var bodies = new List<string>();

                // A peek can return fewer messages than requested even when more are available, so read until a page is empty.
                long fromSequenceNumber = 0;
                while (true)
                {
                    IReadOnlyList<ServiceBusReceivedMessage> page = await receiver.PeekMessagesAsync(PeekPageSize, fromSequenceNumber);
                    if (page.Count == 0)
                    {
                        return bodies;
                    }

                    bodies.AddRange(page.Select(m => Encoding.UTF8.GetString(m.Body.ToArray())));
                    fromSequenceNumber = page[page.Count - 1].SequenceNumber + 1;
                }
            }
            finally
            {
                await client.DisposeAsync();
            }
        }

        /// <summary>
        /// Forwards to the real sender, limits the batch size so that the messages are split, and fails every batch
        /// send after the first one. The forwarded calls run in the caller's ambient transaction.
        /// </summary>
        sealed class FailAfterFirstBatchSender : ServiceBusSender
        {
            readonly ServiceBusSender inner;

            FailAfterFirstBatchSender(ServiceBusSender inner)
            {
                this.inner = inner;
            }

            public int BatchesAccepted { get; private set; }

            public Exception Failure { get; private set; }

            public override string EntityPath => this.inner.EntityPath;

            public static FailAfterFirstBatchSender InstallOnWorkerSender(ServiceBusOrchestrationService service)
            {
                FieldInfo workerSenderField = typeof(ServiceBusOrchestrationService).GetField("workerSender", BindingFlags.Instance | BindingFlags.NonPublic);
                Assert.IsNotNull(workerSenderField, "Field 'workerSender' was not found.");
                object workerSender = workerSenderField.GetValue(service);

                FieldInfo senderField = typeof(AbstractionMessageSender).GetField("sender", BindingFlags.Instance | BindingFlags.NonPublic);
                Assert.IsNotNull(senderField, "Field 'sender' was not found.");

                var wrapper = new FailAfterFirstBatchSender((ServiceBusSender)senderField.GetValue(workerSender));
                senderField.SetValue(workerSender, wrapper);
                return wrapper;
            }

            public override ValueTask<ServiceBusMessageBatch> CreateMessageBatchAsync(CancellationToken cancellationToken = default)
            {
                return this.inner.CreateMessageBatchAsync(new CreateMessageBatchOptions { MaxSizeInBytes = MaxBatchSizeInBytes }, cancellationToken);
            }

            public override ValueTask<ServiceBusMessageBatch> CreateMessageBatchAsync(CreateMessageBatchOptions options, CancellationToken cancellationToken = default)
            {
                return this.inner.CreateMessageBatchAsync(new CreateMessageBatchOptions { MaxSizeInBytes = MaxBatchSizeInBytes }, cancellationToken);
            }

            public override async Task SendMessagesAsync(ServiceBusMessageBatch messageBatch, CancellationToken cancellationToken = default)
            {
                if (this.BatchesAccepted > 0)
                {
                    throw this.Failure = new InvalidOperationException("Simulated failure after the broker accepted the first batch.");
                }

                await this.inner.SendMessagesAsync(messageBatch, cancellationToken);
                this.BatchesAccepted++;
            }

            public override Task SendMessagesAsync(IEnumerable<ServiceBusMessage> messages, CancellationToken cancellationToken = default)
            {
                return this.inner.SendMessagesAsync(messages, cancellationToken);
            }

            public override Task SendMessageAsync(ServiceBusMessage message, CancellationToken cancellationToken = default)
            {
                return this.inner.SendMessageAsync(message, cancellationToken);
            }

            public override Task CloseAsync(CancellationToken cancellationToken = default)
            {
                return this.inner.CloseAsync(cancellationToken);
            }
        }
    }
}
