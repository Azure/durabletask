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
        const long MaxBatchSizeInBytes = 10;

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

            CollectionAssert.AreEqual(Ids(messages), sender.SentBatches.SelectMany(b => b).ToList());
        }

        [TestMethod]
        public async Task OversizedFirstMessageThrowsMessageSizeExceeded()
        {
            var sender = new FakeServiceBusSender(MaxBatchSizeInBytes);
            var messages = new List<ServiceBusMessage> { CreateMessage("big", 11), CreateMessage("m1", 1) };

            ServiceBusException exception = await Assert.ThrowsExceptionAsync<ServiceBusException>(
                () => MessageBatchSender.SendInBatchesAsync(sender, messages));

            Assert.AreEqual(ServiceBusFailureReason.MessageSizeExceeded, exception.Reason);
            StringAssert.Contains(exception.Message, "big");
            Assert.AreEqual(0, sender.SentBatches.Count);
        }

        [TestMethod]
        public async Task OversizedMessageAfterRolloverThrowsMessageSizeExceeded()
        {
            var sender = new FakeServiceBusSender(MaxBatchSizeInBytes);
            var messages = new List<ServiceBusMessage> { CreateMessage("m0", 4), CreateMessage("m1", 4), CreateMessage("big", 11) };

            ServiceBusException exception = await Assert.ThrowsExceptionAsync<ServiceBusException>(
                () => MessageBatchSender.SendInBatchesAsync(sender, messages));

            Assert.AreEqual(ServiceBusFailureReason.MessageSizeExceeded, exception.Reason);
            StringAssert.Contains(exception.Message, "big");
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

        static List<ServiceBusMessage> CreateMessages(int count, int size)
        {
            return Enumerable.Range(0, count).Select(i => CreateMessage($"m{i}", size)).ToList();
        }

        static ServiceBusMessage CreateMessage(string id, int size)
        {
            return new ServiceBusMessage(new byte[size]) { MessageId = id };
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
        /// </summary>
        sealed class FakeServiceBusSender : ServiceBusSender
        {
            readonly long maxBatchSizeInBytes;
            readonly Dictionary<ServiceBusMessageBatch, List<ServiceBusMessage>> batchContents =
                new Dictionary<ServiceBusMessageBatch, List<ServiceBusMessage>>();

            public FakeServiceBusSender(long maxBatchSizeInBytes)
            {
                this.maxBatchSizeInBytes = maxBatchSizeInBytes;
            }

            public override string EntityPath => "test-entity";

            public List<List<string>> SentBatches { get; } = new List<List<string>>();

            public override ValueTask<ServiceBusMessageBatch> CreateMessageBatchAsync(CancellationToken cancellationToken = default)
            {
                var store = new List<ServiceBusMessage>();
                ServiceBusMessageBatch batch = ServiceBusModelFactory.ServiceBusMessageBatch(
                    this.maxBatchSizeInBytes,
                    store,
                    tryAddCallback: m => store.Sum(s => s.Body.ToMemory().Length) + m.Body.ToMemory().Length <= this.maxBatchSizeInBytes);
                this.batchContents[batch] = store;
                return new ValueTask<ServiceBusMessageBatch>(batch);
            }

            public override Task SendMessagesAsync(ServiceBusMessageBatch messageBatch, CancellationToken cancellationToken = default)
            {
                List<ServiceBusMessage> contents = this.batchContents[messageBatch];
                Assert.IsTrue(contents.Count > 0, "Empty batches must not be sent.");
                this.SentBatches.Add(Ids(contents));
                return Task.CompletedTask;
            }
        }
    }
}
