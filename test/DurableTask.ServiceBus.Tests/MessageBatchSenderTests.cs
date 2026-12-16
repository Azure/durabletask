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
    using System.Diagnostics.Tracing;
    using System.Linq;
    using System.Reflection;
    using System.Runtime.CompilerServices;
    using System.Threading;
    using System.Threading.Tasks;
    using System.Transactions;
    using Azure.Core.Amqp;
    using Azure.Messaging.ServiceBus;
    using DurableTask.ServiceBus.Common.Abstraction;
    using Microsoft.VisualStudio.TestTools.UnitTesting;

    [TestClass]
    public class MessageBatchSenderTests
    {
        // Message sizes in the tests are in units, so the batch limit stays above the SDK minimum of 24 bytes.
        const int BytesPerUnit = 10;
        const long MaxBatchSizeInBytes = 10 * BytesPerUnit;

        [TestMethod]
        public async Task MessagesThatFitInOneBatchAreSentInASingleBatch()
        {
            var sender = new FakeServiceBusSender(MaxBatchSizeInBytes);
            List<ServiceBusMessage> messages = CreateMessages(3, 3);

            await MessageBatchSender.SendInBatchesAsync(sender, messages);

            Assert.AreEqual(1, sender.SentBatches.Count);
            CollectionAssert.AreEqual(Ids(messages), sender.SentBatches[0]);
        }

        [TestMethod]
        public async Task EmptyMessageListSendsNothing()
        {
            var sender = new FakeServiceBusSender(MaxBatchSizeInBytes);

            await MessageBatchSender.SendInBatchesAsync(sender, new List<ServiceBusMessage>());

            Assert.AreEqual(0, sender.SentBatches.Count);
        }

        [TestMethod]
        public async Task MessageRejectedByFullBatchIsSentInNextBatch()
        {
            var sender = new FakeServiceBusSender(MaxBatchSizeInBytes);
            List<ServiceBusMessage> messages = CreateMessages(5, 4);

            await MessageBatchSender.SendInBatchesAsync(sender, messages);

            Assert.AreEqual(3, sender.SentBatches.Count);
            CollectionAssert.AreEqual(new[] { "m0", "m1" }, sender.SentBatches[0]);
            CollectionAssert.AreEqual(new[] { "m2", "m3" }, sender.SentBatches[1], "The message rejected by the full batch must start the next batch.");
            CollectionAssert.AreEqual(new[] { "m4" }, sender.SentBatches[2]);
        }

        [TestMethod]
        public async Task AllMessagesAreSentExactlyOnceInOrder()
        {
            var sender = new FakeServiceBusSender(MaxBatchSizeInBytes);
            var messages = new List<ServiceBusMessage>();
            int[] sizes = { 7, 2, 1, 9, 10, 3, 3, 3, 1, 6, 5, 4 };
            for (int i = 0; i < sizes.Length; i++)
            {
                messages.Add(CreateMessage($"m{i}", sizes[i]));
            }

            await MessageBatchSender.SendInBatchesAsync(sender, messages);

            CollectionAssert.AreEqual(Ids(messages), sender.SentIds);
        }

        [TestMethod]
        public async Task MessageLargerThanBatchIsSentAlone()
        {
            var sender = new FakeServiceBusSender(MaxBatchSizeInBytes);
            var messages = new List<ServiceBusMessage> { CreateMessage("big", 11), CreateMessage("m1", 1) };

            await MessageBatchSender.SendInBatchesAsync(sender, messages);

            CollectionAssert.AreEqual(new[] { "alone:big", "batch:m1" }, sender.Sends);
        }

        [TestMethod]
        public async Task PendingBatchIsSentBeforeMessageSentAlone()
        {
            var sender = new FakeServiceBusSender(MaxBatchSizeInBytes);
            var messages = new List<ServiceBusMessage>
            {
                CreateMessage("m0", 4), CreateMessage("m1", 4), CreateMessage("big", 11), CreateMessage("m3", 4), CreateMessage("m4", 4),
            };

            await MessageBatchSender.SendInBatchesAsync(sender, messages);

            CollectionAssert.AreEqual(new[] { "batch:m0,m1", "alone:big", "batch:m3,m4" }, sender.Sends, "Message order must be preserved.");
        }

        [TestMethod]
        public async Task ConsecutiveMessagesLargerThanBatchAreEachSentAlone()
        {
            var sender = new FakeServiceBusSender(MaxBatchSizeInBytes);
            var messages = new List<ServiceBusMessage> { CreateMessage("big0", 11), CreateMessage("big1", 15) };

            await MessageBatchSender.SendInBatchesAsync(sender, messages);

            CollectionAssert.AreEqual(new[] { "alone:big0", "alone:big1" }, sender.Sends);
        }

        [TestMethod]
        public async Task ValueBodyMessageLargerThanBatchIsSentAlone()
        {
            var sender = new FakeServiceBusSender(MaxBatchSizeInBytes);
            var messages = new List<ServiceBusMessage>
            {
                CreateMessage("m0", 4), CreateValueMessage("value-alone", 11), CreateMessage("m2", 4),
            };

            using (var traces = new TraceCapture())
            {
                await MessageBatchSender.SendInBatchesAsync(sender, messages);

                CollectionAssert.AreEqual(new[] { "batch:m0", "alone:value-alone", "batch:m2" }, sender.Sends);
                string trace = traces.Single("MessageId: 'value-alone'");
                StringAssert.Contains(trace, "MessageBatchSender-SendInBatchesAsync-SendingAlone");
                Assert.IsFalse(trace.Contains("body bytes"), "The body size is unknown for value bodies and must be omitted.");
            }
        }

        [TestMethod]
        public async Task SequenceBodyMessageLargerThanBatchIsSentAlone()
        {
            var sender = new FakeServiceBusSender(MaxBatchSizeInBytes);
            var messages = new List<ServiceBusMessage> { CreateMessage("m0", 4), CreateSequenceMessage("sequence-alone", 11) };

            using (var traces = new TraceCapture())
            {
                await MessageBatchSender.SendInBatchesAsync(sender, messages);

                CollectionAssert.AreEqual(new[] { "batch:m0", "alone:sequence-alone" }, sender.Sends);
                StringAssert.Contains(traces.Single("MessageId: 'sequence-alone'"), "MessageBatchSender-SendInBatchesAsync-SendingAlone");
            }
        }

        [TestMethod]
        public async Task LaterFailureOnValueBodyMessagePreservesOriginalException()
        {
            var sender = new FakeServiceBusSender(MaxBatchSizeInBytes) { FailOnSendAlone = true };
            var messages = new List<ServiceBusMessage>
            {
                CreateMessage("m0", 4), CreateMessage("m1", 4), CreateValueMessage("value-failed", 11),
            };

            using (var traces = new TraceCapture())
            {
                ServiceBusException exception = await SendInTransactionExpectingAbortAsync<ServiceBusException>(sender, messages);

                Assert.AreSame(sender.LastFailure, exception, "The original send exception must be rethrown.");
                CollectionAssert.AreEqual(new[] { "batch:m0,m1" }, sender.Sends);
                string partialSend = traces.Single("MessageBatchSender-SendInBatchesAsync-PartialSend", "MessageId: 'value-failed'");
                StringAssert.Contains(partialSend, "first 2 message(s)");
            }
        }

        [TestMethod]
        public void DescribeMessageIncludesBodySizeForDataBody()
        {
            ServiceBusMessage message = CreateMessage("data", 4);
            message.SessionId = "instance-1";

            string description = MessageBatchSender.DescribeMessage(message, 3);

            Assert.AreEqual("Message at position 3 (MessageId: 'data', SessionId: 'instance-1', 40 body bytes)", description);
        }

        [TestMethod]
        public void DescribeMessageOmitsBodySizeForValueAndSequenceBodies()
        {
            Assert.AreEqual(
                "Message at position 1 (MessageId: 'value', SessionId: '')",
                MessageBatchSender.DescribeMessage(CreateValueMessage("value", 1), 1));
            Assert.AreEqual(
                "Message at position 2 (MessageId: 'sequence', SessionId: '')",
                MessageBatchSender.DescribeMessage(CreateSequenceMessage("sequence", 1), 2));
        }

        [TestMethod]
        public async Task MessageLargerThanEntityLimitPropagatesMessageSizeExceeded()
        {
            var sender = new FakeServiceBusSender(MaxBatchSizeInBytes, maxMessageSizeInBytes: 20 * BytesPerUnit);
            var messages = new List<ServiceBusMessage> { CreateMessage("m0", 4), CreateMessage("huge", 21) };

            ServiceBusException exception = await SendInTransactionExpectingAbortAsync<ServiceBusException>(sender, messages);

            Assert.AreEqual(ServiceBusFailureReason.MessageSizeExceeded, exception.Reason);
            CollectionAssert.AreEqual(new[] { "batch:m0" }, sender.Sends);
        }

        [TestMethod]
        public async Task SendFailureOnSecondBatchPropagatesAndStopsSending()
        {
            var sender = new FakeServiceBusSender(MaxBatchSizeInBytes) { FailOnBatchSend = 2 };
            List<ServiceBusMessage> messages = CreateMessages(5, 4);

            ServiceBusException exception = await SendInTransactionExpectingAbortAsync<ServiceBusException>(sender, messages);

            Assert.AreEqual(ServiceBusFailureReason.ServiceCommunicationProblem, exception.Reason);
            CollectionAssert.AreEqual(new[] { "batch:m0,m1" }, sender.Sends, "No send must happen after the failed one.");
        }

        [TestMethod]
        public async Task CreateBatchFailureAfterFirstSendPropagates()
        {
            var sender = new FakeServiceBusSender(MaxBatchSizeInBytes) { FailOnBatchCreate = 2 };
            List<ServiceBusMessage> messages = CreateMessages(5, 4);

            ServiceBusException exception = await SendInTransactionExpectingAbortAsync<ServiceBusException>(sender, messages);

            Assert.AreEqual(ServiceBusFailureReason.ServiceCommunicationProblem, exception.Reason);
            CollectionAssert.AreEqual(new[] { "batch:m0,m1" }, sender.Sends);
        }

        [TestMethod]
        public async Task SendAloneFailurePropagatesAndStopsSending()
        {
            var sender = new FakeServiceBusSender(MaxBatchSizeInBytes) { FailOnSendAlone = true };
            var messages = new List<ServiceBusMessage> { CreateMessage("m0", 4), CreateMessage("big", 11), CreateMessage("m2", 4) };

            ServiceBusException exception = await SendInTransactionExpectingAbortAsync<ServiceBusException>(sender, messages);

            Assert.AreEqual(ServiceBusFailureReason.ServiceCommunicationProblem, exception.Reason);
            CollectionAssert.AreEqual(new[] { "batch:m0" }, sender.Sends);
        }

        [TestMethod]
        public async Task EnumerationFailureAfterFirstBatchCannotBeCommittedByCaller()
        {
            var sender = new FakeServiceBusSender(MaxBatchSizeInBytes);

            var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled);
            try
            {
                await SendInTransactionExpectingAbortAsync<InvalidOperationException>(sender, MessagesThenFailure(CreateMessages(3, 4)));
                CollectionAssert.AreEqual(new[] { "batch:m0,m1" }, sender.Sends);

                // A caller that catches the failure and completes its scope must not commit the batch already sent.
                scope.Complete();
            }
            catch
            {
                scope.Dispose();
                throw;
            }

            Assert.ThrowsException<TransactionAbortedException>(() => scope.Dispose());
        }

        [TestMethod]
        public async Task FakeBatchReportsConfiguredMaximumSize()
        {
            var sender = new FakeServiceBusSender(MaxBatchSizeInBytes);

            using (ServiceBusMessageBatch batch = await sender.CreateMessageBatchAsync())
            {
                Assert.AreEqual(MaxBatchSizeInBytes, batch.MaxSizeInBytes);
            }
        }

        [TestMethod]
        public async Task MessageSenderSplitsMessagesAcrossBatchesInsideTransaction()
        {
            var sender = new FakeServiceBusSender(MaxBatchSizeInBytes);
            MessageSender messageSender = CreateWithSender<MessageSender>(sender);
            List<ServiceBusMessage> messages = CreateMessages(5, 4);

            using (new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
            {
                await messageSender.SendAsync(messages.Select(m => (Message)m));
                Assert.AreEqual(TransactionStatus.Active, Transaction.Current.TransactionInformation.Status,
                    "A successful send must leave the ambient transaction committable.");
            }

            Assert.AreEqual(3, sender.SentBatches.Count);
            CollectionAssert.AreEqual(Ids(messages), sender.SentBatches.SelectMany(b => b).ToList());
        }

        [TestMethod]
        public async Task QueueClientSplitsMessagesAcrossBatchesInsideTransaction()
        {
            var sender = new FakeServiceBusSender(MaxBatchSizeInBytes);
            QueueClient queueClient = CreateWithSender<QueueClient>(sender);
            List<ServiceBusMessage> messages = CreateMessages(5, 4);

            using (new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
            {
                await queueClient.SendAsync(messages.Select(m => (Message)m).ToList());
            }

            Assert.AreEqual(3, sender.SentBatches.Count);
            CollectionAssert.AreEqual(Ids(messages), sender.SentBatches.SelectMany(b => b).ToList());
        }

        [TestMethod]
        public async Task QueueClientSendsMessageLargerThanBatchAloneInsideTransaction()
        {
            var sender = new FakeServiceBusSender(MaxBatchSizeInBytes);
            QueueClient queueClient = CreateWithSender<QueueClient>(sender);

            using (new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
            {
                await queueClient.SendAsync(new List<Message> { CreateMessage("big", 15) });
            }

            CollectionAssert.AreEqual(new[] { "alone:big" }, sender.Sends);
        }

        [TestMethod]
        public async Task OutsideTransactionMessageSenderSendsAllMessagesInOneAtomicSend()
        {
            var sender = new FakeServiceBusSender(MaxBatchSizeInBytes);
            MessageSender messageSender = CreateWithSender<MessageSender>(sender);
            List<ServiceBusMessage> messages = CreateMessages(3, 3);

            await messageSender.SendAsync(messages.Select(m => (Message)m));

            CollectionAssert.AreEqual(new[] { "all:m0,m1,m2" }, sender.Sends);
            Assert.AreEqual(0, sender.BatchesCreated, "Outside a transaction, the messages must not be split into batches.");
        }

        [TestMethod]
        public async Task OutsideTransactionMessagesThatDoNotFitThrowAndSendNothing()
        {
            var sender = new FakeServiceBusSender(MaxBatchSizeInBytes);
            MessageSender messageSender = CreateWithSender<MessageSender>(sender);
            List<ServiceBusMessage> messages = CreateMessages(5, 4);

            ServiceBusException exception = await Assert.ThrowsExceptionAsync<ServiceBusException>(
                () => messageSender.SendAsync(messages.Select(m => (Message)m)));

            Assert.AreEqual(ServiceBusFailureReason.MessageSizeExceeded, exception.Reason);
            Assert.AreEqual(0, sender.Sends.Count, "No message may be delivered when the send fails.");
        }

        [TestMethod]
        public async Task OutsideTransactionFailureSendsNothingSoRetryDeliversEachMessageOnce()
        {
            var sender = new FakeServiceBusSender(MaxBatchSizeInBytes) { FailOnSendAll = 1 };
            QueueClient queueClient = CreateWithSender<QueueClient>(sender);
            List<Message> messages = CreateMessages(3, 3).Select(m => (Message)m).ToList();

            ServiceBusException exception = await Assert.ThrowsExceptionAsync<ServiceBusException>(
                () => queueClient.SendAsync(messages));

            Assert.AreSame(sender.LastFailure, exception);
            Assert.AreEqual(0, sender.Sends.Count, "No message may be delivered when the send fails.");

            await queueClient.SendAsync(messages);

            CollectionAssert.AreEqual(new[] { "all:m0,m1,m2" }, sender.Sends);
            CollectionAssert.AreEqual(new[] { "m0", "m1", "m2" }, sender.SentIds, "Retrying the whole list must not duplicate messages.");
        }

        [TestMethod]
        public async Task OutsideTransactionQueueClientSendsSingleMessageLargerThanBatch()
        {
            var sender = new FakeServiceBusSender(MaxBatchSizeInBytes);
            QueueClient queueClient = CreateWithSender<QueueClient>(sender);

            await queueClient.SendAsync(new List<Message> { CreateMessage("big", 15) });

            CollectionAssert.AreEqual(new[] { "all:big" }, sender.Sends);
        }

        [TestMethod]
        public async Task SuppressedTransactionIsTreatedAsOutsideTransaction()
        {
            var sender = new FakeServiceBusSender(MaxBatchSizeInBytes);
            List<ServiceBusMessage> messages = CreateMessages(5, 4);

            using (new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
            using (new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled))
            {
                await Assert.ThrowsExceptionAsync<ServiceBusException>(() => MessageBatchSender.SendAsync(sender, messages));
            }

            Assert.AreEqual(0, sender.Sends.Count);
        }

        [TestMethod]
        public async Task OutsideTransactionEmptyListSendsNothing()
        {
            var sender = new FakeServiceBusSender(MaxBatchSizeInBytes);

            await MessageBatchSender.SendAsync(sender, new List<ServiceBusMessage>());

            Assert.AreEqual(0, sender.Sends.Count);
        }

        static List<ServiceBusMessage> CreateMessages(int count, int size)
        {
            return Enumerable.Range(0, count).Select(i => CreateMessage($"m{i}", size)).ToList();
        }

        static ServiceBusMessage CreateMessage(string id, int size)
        {
            return new ServiceBusMessage(new byte[size * BytesPerUnit]) { MessageId = id };
        }

        static ServiceBusMessage CreateValueMessage(string id, int size)
        {
            var amqpMessage = new AmqpAnnotatedMessage(AmqpMessageBody.FromValue(new string('v', size * BytesPerUnit)));
            return new ServiceBusMessage(amqpMessage) { MessageId = id };
        }

        static ServiceBusMessage CreateSequenceMessage(string id, int size)
        {
            var sequence = new List<IList<object>> { new List<object> { new string('s', size * BytesPerUnit) } };
            var amqpMessage = new AmqpAnnotatedMessage(AmqpMessageBody.FromSequence(sequence));
            return new ServiceBusMessage(amqpMessage) { MessageId = id };
        }

        /// <summary>
        /// Body size used by the fake. Reading <see cref="ServiceBusMessage.Body"/> would throw for value and sequence bodies.
        /// </summary>
        static long FakeBodySize(ServiceBusMessage message)
        {
            AmqpMessageBody body = message.GetRawAmqpMessage().Body;
            if (body.TryGetData(out IEnumerable<ReadOnlyMemory<byte>> data))
            {
                return data.Sum(segment => (long)segment.Length);
            }

            if (body.TryGetValue(out object value))
            {
                return value is string text ? text.Length : 0;
            }

            if (body.TryGetSequence(out IEnumerable<IList<object>> sequence))
            {
                return sequence.SelectMany(section => section).OfType<string>().Sum(text => (long)text.Length);
            }

            return 0;
        }

        static List<string> Ids(IEnumerable<ServiceBusMessage> messages)
        {
            return messages.Select(m => m.MessageId).ToList();
        }

        /// <summary>
        /// Sends through <see cref="MessageBatchSender.SendAsync"/> inside an ambient transaction, expects it to fail,
        /// and checks that the transaction is already aborted when the caller catches the exception.
        /// </summary>
        static async Task<TException> SendInTransactionExpectingAbortAsync<TException>(
            ServiceBusSender sender,
            IEnumerable<ServiceBusMessage> messages)
            where TException : Exception
        {
            using (Transaction.Current == null ? new TransactionScope(TransactionScopeAsyncFlowOption.Enabled) : null)
            {
                TException exception = await Assert.ThrowsExceptionAsync<TException>(
                    () => MessageBatchSender.SendAsync(sender, messages));
                Assert.AreEqual(TransactionStatus.Aborted, Transaction.Current.TransactionInformation.Status,
                    "A caught send failure must abort the ambient transaction.");
                return exception;
            }
        }

        static IEnumerable<ServiceBusMessage> MessagesThenFailure(IEnumerable<ServiceBusMessage> messages)
        {
            foreach (ServiceBusMessage message in messages)
            {
                yield return message;
            }

            throw new InvalidOperationException("Simulated enumeration failure.");
        }

        static T CreateWithSender<T>(ServiceBusSender sender)
        {
#if NETFRAMEWORK
            var instance = (T)System.Runtime.Serialization.FormatterServices.GetUninitializedObject(typeof(T));
#else
            var instance = (T)RuntimeHelpers.GetUninitializedObject(typeof(T));
#endif
            FieldInfo field = typeof(T).GetField("sender", BindingFlags.Instance | BindingFlags.NonPublic);
            Assert.IsNotNull(field, $"Field 'sender' was not found on {typeof(T).Name}.");
            field.SetValue(instance, sender);
            return instance;
        }

        /// <summary>
        /// Sender whose batches accept messages while the sum of their body sizes fits in the maximum batch size.
        /// Messages sent alone are rejected with <see cref="ServiceBusFailureReason.MessageSizeExceeded"/> above the entity limit.
        /// </summary>
        sealed class FakeServiceBusSender : ServiceBusSender
        {
            readonly long maxBatchSizeInBytes;
            readonly long maxMessageSizeInBytes;
            readonly Dictionary<ServiceBusMessageBatch, List<ServiceBusMessage>> batchContents =
                new Dictionary<ServiceBusMessageBatch, List<ServiceBusMessage>>();

            public FakeServiceBusSender(long maxBatchSizeInBytes, long maxMessageSizeInBytes = long.MaxValue)
            {
                this.maxBatchSizeInBytes = maxBatchSizeInBytes;
                this.maxMessageSizeInBytes = maxMessageSizeInBytes;
            }

            public override string EntityPath => "test-entity";

            public List<List<string>> SentBatches { get; } = new List<List<string>>();

            /// <summary>
            /// Every send in order, as "batch:id1,id2" or "alone:id".
            /// </summary>
            public List<string> Sends { get; } = new List<string>();

            public List<string> SentIds { get; } = new List<string>();

            /// <summary>1-based index of the batch send that fails; 0 means never.</summary>
            public int FailOnBatchSend { get; set; }

            /// <summary>1-based index of the batch creation that fails; 0 means never.</summary>
            public int FailOnBatchCreate { get; set; }

            public bool FailOnSendAlone { get; set; }

            /// <summary>1-based index of the atomic list send that fails; 0 means never.</summary>
            public int FailOnSendAll { get; set; }

            public int BatchesCreated => this.batchCreateCount;

            public Exception LastFailure { get; private set; }

            int batchSendCount;
            int batchCreateCount;
            int sendAllCount;

            static ServiceBusException TransientFailure() =>
                new ServiceBusException("Simulated failure.", ServiceBusFailureReason.ServiceCommunicationProblem);

            public override ValueTask<ServiceBusMessageBatch> CreateMessageBatchAsync(CancellationToken cancellationToken = default)
            {
                if (++this.batchCreateCount == this.FailOnBatchCreate)
                {
                    throw TransientFailure();
                }

                var store = new List<ServiceBusMessage>();
                ServiceBusMessageBatch batch = ServiceBusModelFactory.ServiceBusMessageBatch(
                    this.maxBatchSizeInBytes,
                    store,
                    new CreateMessageBatchOptions { MaxSizeInBytes = this.maxBatchSizeInBytes },
                    tryAddCallback: m => store.Sum(FakeBodySize) + FakeBodySize(m) <= this.maxBatchSizeInBytes);
                this.batchContents[batch] = store;
                return new ValueTask<ServiceBusMessageBatch>(batch);
            }

            public override Task SendMessagesAsync(ServiceBusMessageBatch messageBatch, CancellationToken cancellationToken = default)
            {
                if (++this.batchSendCount == this.FailOnBatchSend)
                {
                    throw TransientFailure();
                }

                List<ServiceBusMessage> contents = this.batchContents[messageBatch];
                Assert.IsTrue(contents.Count > 0, "Empty batches must not be sent.");
                List<string> ids = Ids(contents);
                this.SentBatches.Add(ids);
                this.Sends.Add("batch:" + string.Join(",", ids));
                this.SentIds.AddRange(ids);
                return Task.CompletedTask;
            }

            public override Task SendMessageAsync(ServiceBusMessage message, CancellationToken cancellationToken = default)
            {
                if (this.FailOnSendAlone)
                {
                    throw this.LastFailure = TransientFailure();
                }

                if (FakeBodySize(message) > this.maxMessageSizeInBytes)
                {
                    throw new ServiceBusException("Message too large for the entity.", ServiceBusFailureReason.MessageSizeExceeded);
                }

                this.Sends.Add("alone:" + message.MessageId);
                this.SentIds.Add(message.MessageId);
                return Task.CompletedTask;
            }

            /// <summary>
            /// Atomic send of a list: either all messages are recorded or none. Several messages must fit in one batch;
            /// a single message is checked against the entity limit.
            /// </summary>
            public override Task SendMessagesAsync(IEnumerable<ServiceBusMessage> messages, CancellationToken cancellationToken = default)
            {
                List<ServiceBusMessage> messageList = messages.ToList();
                Assert.IsTrue(messageList.Count > 0, "Empty lists must not be sent.");

                if (++this.sendAllCount == this.FailOnSendAll)
                {
                    throw this.LastFailure = TransientFailure();
                }

                long totalSize = messageList.Sum(FakeBodySize);
                long limit = messageList.Count == 1 ? this.maxMessageSizeInBytes : this.maxBatchSizeInBytes;
                if (totalSize > limit)
                {
                    throw new ServiceBusException("Messages too large for a single send.", ServiceBusFailureReason.MessageSizeExceeded);
                }

                List<string> ids = Ids(messageList);
                this.Sends.Add("all:" + string.Join(",", ids));
                this.SentIds.AddRange(ids);
                return Task.CompletedTask;
            }
        }

        /// <summary>
        /// Enables DurableTask-Core tracing so the trace message callbacks run, and captures the written events.
        /// </summary>
        sealed class TraceCapture : EventListener
        {
            readonly ConcurrentQueue<string> events = new ConcurrentQueue<string>();

            /// <summary>
            /// Returns the single captured event containing all the given fragments.
            /// Fails if the trace callback threw, because TraceHelper then writes WriteEventFailed instead.
            /// </summary>
            public string Single(params string[] fragments)
            {
                List<string> matches = this.events.Where(e => fragments.All(e.Contains)).ToList();
                Assert.IsFalse(
                    this.events.Any(e => e.Contains("WriteEventFailed") && e.Contains(nameof(NotSupportedException))),
                    "Building a trace message must not throw.");
                Assert.AreEqual(1, matches.Count, $"Expected one trace containing: {string.Join(", ", fragments)}");
                return matches[0];
            }

            protected override void OnEventSourceCreated(EventSource eventSource)
            {
                if (eventSource.Name == "DurableTask-Core")
                {
                    this.EnableEvents(eventSource, EventLevel.Verbose);
                }
            }

            protected override void OnEventWritten(EventWrittenEventArgs eventData)
            {
                if (eventData.Payload != null)
                {
                    this.events.Enqueue(string.Join("|", eventData.Payload.Select(p => p?.ToString())));
                }
            }
        }
    }
}
