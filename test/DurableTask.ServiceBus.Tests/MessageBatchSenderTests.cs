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
    using System.Collections.Generic;
    using System.Linq;
    using System.Reflection;
    using System.Runtime.CompilerServices;
    using System.Threading;
    using System.Threading.Tasks;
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
        public async Task MessageLargerThanEntityLimitPropagatesMessageSizeExceeded()
        {
            var sender = new FakeServiceBusSender(MaxBatchSizeInBytes, maxMessageSizeInBytes: 20 * BytesPerUnit);
            var messages = new List<ServiceBusMessage> { CreateMessage("m0", 4), CreateMessage("huge", 21) };

            ServiceBusException exception = await Assert.ThrowsExceptionAsync<ServiceBusException>(
                () => MessageBatchSender.SendInBatchesAsync(sender, messages));

            Assert.AreEqual(ServiceBusFailureReason.MessageSizeExceeded, exception.Reason);
            CollectionAssert.AreEqual(new[] { "batch:m0" }, sender.Sends);
        }

        [TestMethod]
        public async Task SendFailureOnSecondBatchPropagatesAndStopsSending()
        {
            var sender = new FakeServiceBusSender(MaxBatchSizeInBytes) { FailOnBatchSend = 2 };
            List<ServiceBusMessage> messages = CreateMessages(5, 4);

            ServiceBusException exception = await Assert.ThrowsExceptionAsync<ServiceBusException>(
                () => MessageBatchSender.SendInBatchesAsync(sender, messages));

            Assert.AreEqual(ServiceBusFailureReason.ServiceCommunicationProblem, exception.Reason);
            CollectionAssert.AreEqual(new[] { "batch:m0,m1" }, sender.Sends, "No send must happen after the failed one.");
        }

        [TestMethod]
        public async Task CreateBatchFailureAfterFirstSendPropagates()
        {
            var sender = new FakeServiceBusSender(MaxBatchSizeInBytes) { FailOnBatchCreate = 2 };
            List<ServiceBusMessage> messages = CreateMessages(5, 4);

            ServiceBusException exception = await Assert.ThrowsExceptionAsync<ServiceBusException>(
                () => MessageBatchSender.SendInBatchesAsync(sender, messages));

            Assert.AreEqual(ServiceBusFailureReason.ServiceCommunicationProblem, exception.Reason);
            CollectionAssert.AreEqual(new[] { "batch:m0,m1" }, sender.Sends);
        }

        [TestMethod]
        public async Task SendAloneFailurePropagatesAndStopsSending()
        {
            var sender = new FakeServiceBusSender(MaxBatchSizeInBytes) { FailOnSendAlone = true };
            var messages = new List<ServiceBusMessage> { CreateMessage("m0", 4), CreateMessage("big", 11), CreateMessage("m2", 4) };

            ServiceBusException exception = await Assert.ThrowsExceptionAsync<ServiceBusException>(
                () => MessageBatchSender.SendInBatchesAsync(sender, messages));

            Assert.AreEqual(ServiceBusFailureReason.ServiceCommunicationProblem, exception.Reason);
            CollectionAssert.AreEqual(new[] { "batch:m0" }, sender.Sends);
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
        public async Task MessageSenderSplitsMessagesAcrossBatches()
        {
            var sender = new FakeServiceBusSender(MaxBatchSizeInBytes);
            MessageSender messageSender = CreateWithSender<MessageSender>(sender);
            List<ServiceBusMessage> messages = CreateMessages(5, 4);

            await messageSender.SendAsync(messages.Select(m => (Message)m));

            Assert.AreEqual(3, sender.SentBatches.Count);
            CollectionAssert.AreEqual(Ids(messages), sender.SentBatches.SelectMany(b => b).ToList());
        }

        [TestMethod]
        public async Task QueueClientSplitsMessagesAcrossBatches()
        {
            var sender = new FakeServiceBusSender(MaxBatchSizeInBytes);
            QueueClient queueClient = CreateWithSender<QueueClient>(sender);
            List<ServiceBusMessage> messages = CreateMessages(5, 4);

            await queueClient.SendAsync(messages.Select(m => (Message)m).ToList());

            Assert.AreEqual(3, sender.SentBatches.Count);
            CollectionAssert.AreEqual(Ids(messages), sender.SentBatches.SelectMany(b => b).ToList());
        }

        [TestMethod]
        public async Task QueueClientSendsMessageLargerThanBatchAlone()
        {
            var sender = new FakeServiceBusSender(MaxBatchSizeInBytes);
            QueueClient queueClient = CreateWithSender<QueueClient>(sender);

            await queueClient.SendAsync(new List<Message> { CreateMessage("big", 15) });

            CollectionAssert.AreEqual(new[] { "alone:big" }, sender.Sends);
        }

        static List<ServiceBusMessage> CreateMessages(int count, int size)
        {
            return Enumerable.Range(0, count).Select(i => CreateMessage($"m{i}", size)).ToList();
        }

        static ServiceBusMessage CreateMessage(string id, int size)
        {
            return new ServiceBusMessage(new byte[size * BytesPerUnit]) { MessageId = id };
        }

        static List<string> Ids(IEnumerable<ServiceBusMessage> messages)
        {
            return messages.Select(m => m.MessageId).ToList();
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

            int batchSendCount;
            int batchCreateCount;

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
                    tryAddCallback: m => store.Sum(s => s.Body.ToMemory().Length) + m.Body.ToMemory().Length <= this.maxBatchSizeInBytes);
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
                    throw TransientFailure();
                }

                if (message.Body.ToMemory().Length > this.maxMessageSizeInBytes)
                {
                    throw new ServiceBusException("Message too large for the entity.", ServiceBusFailureReason.MessageSizeExceeded);
                }

                this.Sends.Add("alone:" + message.MessageId);
                this.SentIds.Add(message.MessageId);
                return Task.CompletedTask;
            }
        }
    }
}
