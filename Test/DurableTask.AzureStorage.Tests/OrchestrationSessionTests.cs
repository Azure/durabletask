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
    using System.Diagnostics;
    using System.Linq;
    using System.Reflection;
    using System.Threading;
    using System.Threading.Tasks;
    using Azure.Storage.Queues.Models;
    using DurableTask.AzureStorage.Messaging;
    using DurableTask.AzureStorage.Monitoring;
    using DurableTask.AzureStorage.Storage;
    using DurableTask.AzureStorage.Tracking;
    using DurableTask.Core;
    using DurableTask.Core.History;
    using Microsoft.VisualStudio.TestTools.UnitTesting;
    using Moq;

    /// <summary>
    /// Tests for orchestration sessions and start-message filtering.
    /// </summary>
    [TestClass]
    public class OrchestrationSessionTests
    {
        [DataTestMethod]
        [DataRow(7)]
        [DataRow(null)]
        public async Task ExecutionStarted_PurgedExecutionIsDiscardedAndRecreationWaitsForPending(int? staleGeneration)
        {
            // 1. Keep the purged execution ID and generation, as the source tombstone does.
            const string instanceId = "purged-instance";
            AzureStorageOrchestrationServiceSettings settings = new()
            {
                StorageAccountClientProvider = new StorageAccountClientProvider("UseDevelopmentStorage=true"),
                UseInstanceTableEtag = true,
            };
            AzureStorageClient storage = new(settings);
            MessageManager messages = new(settings, storage, "purged-largemessages");
            Mock<ControlQueue> queue = new(
                MockBehavior.Strict,
                storage,
                "purged-control-00",
                messages);
            queue.Setup(value => value.Dispose()).CallBase();
            using ControlQueue control = queue.Object;
            InstanceStatus source = new(new OrchestrationState
            {
                OrchestrationInstance = new OrchestrationInstance { InstanceId = instanceId, ExecutionId = "old" },
                OrchestrationStatus = (OrchestrationStatus)(-1),
                Generation = 7,
            });
            Mock<ITrackingStore> tracking = new(MockBehavior.Strict);
            tracking.Setup(store => store.FetchInstanceStatusAsync(
                It.IsAny<IEnumerable<string>>(),
                It.IsAny<CancellationToken>())).Returns(() => ReadStatusAsync());
            using OrchestrationSessionManager manager = new(
                "testaccount",
                settings,
                storage.Stats,
                tracking.Object);
            MethodInfo filter = typeof(OrchestrationSessionManager).GetMethod(
                "DedupeExecutionStartedMessagesAsync",
                BindingFlags.Instance | BindingFlags.NonPublic);
            Assert.IsNotNull(filter);
            MessageData stale = CreateStart("old", staleGeneration);
            MessageData recreate = CreateStart("new", 8);
            TaskCompletionSource<bool> deleted = new(TaskCreationOptions.RunContinuationsAsynchronously);
            TaskCompletionSource<bool> deferred = new(TaskCreationOptions.RunContinuationsAsynchronously);
            queue.Setup(value => value.DeleteMessageAsync(stale, null))
                .Callback(() => { deleted.TrySetResult(true); })
                .Returns(Task.CompletedTask);
            queue.Setup(value => value.AbandonMessageAsync(recreate, It.IsAny<string>(), null))
                .Callback(() => { deferred.TrySetResult(true); })
                .Returns(Task.CompletedTask);

            // 2. The old start is discarded even when its generation is missing.
            Assert.AreEqual(0, (await FilterAsync(stale)).Count());
            Assert.AreSame(deleted.Task, await Task.WhenAny(deleted.Task, Task.Delay(TimeSpan.FromSeconds(5))));

            // 3. A new execution waits until its Pending row replaces the tombstone.
            Assert.AreEqual(0, (await FilterAsync(recreate)).Count());
            Assert.AreSame(deferred.Task, await Task.WhenAny(deferred.Task, Task.Delay(TimeSpan.FromSeconds(5))));

            // 4. The same new start is admitted after the instance row is written.
            source.State.OrchestrationInstance.ExecutionId = "new";
            source.State.OrchestrationStatus = OrchestrationStatus.Pending;
            source.State.Generation = 8;
            Assert.AreSame(recreate, (await FilterAsync(recreate)).Single());
            Assert.AreSame(source, recreate.MessageMetadata);
            queue.Verify(value => value.DeleteMessageAsync(stale, null), Times.Once);
            queue.Verify(value => value.AbandonMessageAsync(recreate, It.IsAny<string>(), null), Times.Once);
            queue.VerifyNoOtherCalls();

            Task<IEnumerable<MessageData>> FilterAsync(MessageData message) =>
                (Task<IEnumerable<MessageData>>)filter.Invoke(
                    manager,
                    new object[] { control, new[] { message }, Guid.NewGuid(), CancellationToken.None });

            async IAsyncEnumerable<InstanceStatus> ReadStatusAsync()
            {
                await Task.Yield();
                yield return source;
            }

            MessageData CreateStart(string executionId, int? generation)
            {
                OrchestrationInstance instance = new()
                {
                    InstanceId = instanceId,
                    ExecutionId = executionId,
                };
                TaskMessage taskMessage = new()
                {
                    OrchestrationInstance = instance,
                    Event = new ExecutionStartedEvent(-1, null)
                    {
                        Name = "Test",
                        OrchestrationInstance = instance,
                        Generation = generation,
                    },
                };
                return new MessageData(
                    taskMessage,
                    Guid.NewGuid(),
                    "purged-control-00",
                    orchestrationEpisode: null,
                    sender: new OrchestrationInstance { InstanceId = "client" })
                {
                    OriginalQueueMessage = QueuesModelFactory.QueueMessage(executionId, "receipt", "{}", 1),
                };
            }
        }

        /// <summary>
        /// Verifies that <see cref="AsyncAutoResetEvent.WaitAsync(TimeSpan, CancellationToken)"/>
        /// exits immediately when the cancellation token is cancelled.
        /// </summary>
        [TestMethod]
        public async Task WaitAsync_CancellationToken_ExitsImmediately()
        {
            var resetEvent = new AsyncAutoResetEvent(signaled: false);
            using var cts = new CancellationTokenSource();

            TimeSpan longTimeout = TimeSpan.FromSeconds(30);
            Task<bool> waitTask = resetEvent.WaitAsync(longTimeout, cts.Token);

            Assert.IsFalse(waitTask.IsCompleted, "Wait should not complete immediately");

            var stopwatch = Stopwatch.StartNew();
            cts.Cancel();

            bool result = await waitTask;
            stopwatch.Stop();

            Assert.IsFalse(result, "Cancellation should return false (no signal received)");
            Assert.IsTrue(
                stopwatch.ElapsedMilliseconds < 5000,
                $"Cancellation should complete in under 5s, but took {stopwatch.ElapsedMilliseconds}ms");
        }

        /// <summary>
        /// Verifies that signaling still returns true when a cancellation token is provided.
        /// </summary>
        [TestMethod]
        public async Task WaitAsync_WithCancellationToken_SignalStillWorks()
        {
            var resetEvent = new AsyncAutoResetEvent(signaled: false);
            using var cts = new CancellationTokenSource();

            Task<bool> waitTask = resetEvent.WaitAsync(TimeSpan.FromSeconds(30), cts.Token);
            Assert.IsFalse(waitTask.IsCompleted);

            resetEvent.Set();

            Task winner = await Task.WhenAny(waitTask, Task.Delay(TimeSpan.FromSeconds(5)));
            Assert.IsTrue(winner == waitTask, "Signal should wake the waiter");
            Assert.IsTrue(waitTask.Result, "Wait result should be true when signaled");
        }

        /// <summary>
        /// Verifies that the wait returns false on timeout when a cancellation token is provided but not cancelled.
        /// </summary>
        [TestMethod]
        public async Task WaitAsync_WithCancellationToken_TimeoutStillWorks()
        {
            var resetEvent = new AsyncAutoResetEvent(signaled: false);
            using var cts = new CancellationTokenSource();

            bool result = await resetEvent.WaitAsync(TimeSpan.FromMilliseconds(100), cts.Token);

            Assert.IsFalse(result, "Wait should return false on timeout");
        }

        /// <summary>
        /// Verifies that all queued waiters return false when the token is cancelled.
        /// </summary>
        [TestMethod]
        public async Task WaitAsync_CancellationToken_MultipleWaiters()
        {
            var resetEvent = new AsyncAutoResetEvent(signaled: false);
            using var cts = new CancellationTokenSource();

            var waiters = new List<Task<bool>>();
            for (int i = 0; i < 5; i++)
            {
                waiters.Add(resetEvent.WaitAsync(TimeSpan.FromSeconds(30), cts.Token));
            }

            foreach (var waiter in waiters)
            {
                Assert.IsFalse(waiter.IsCompleted);
            }

            var stopwatch = Stopwatch.StartNew();
            cts.Cancel();

            // All waiters should return false (cancelled = not signaled)
            await Task.WhenAll(
                waiters.Select(
                    async waiter =>
                    {
                        bool result = await waiter;
                        Assert.IsFalse(result, "Cancelled waiter should return false");
                    }));

            stopwatch.Stop();

            Assert.IsTrue(
                stopwatch.ElapsedMilliseconds < 5000,
                $"All waiters should complete in under 5s, but took {stopwatch.ElapsedMilliseconds}ms");
        }

        /// <summary>
        /// Verifies that a pre-cancelled token causes WaitAsync to return false immediately.
        /// </summary>
        [TestMethod]
        public async Task WaitAsync_AlreadyCancelledToken_ReturnsFalseImmediately()
        {
            var resetEvent = new AsyncAutoResetEvent(signaled: false);
            using var cts = new CancellationTokenSource();
            cts.Cancel(); // Pre-cancel

            var stopwatch = Stopwatch.StartNew();
            bool result = await resetEvent.WaitAsync(TimeSpan.FromSeconds(30), cts.Token);
            stopwatch.Stop();

            Assert.IsFalse(result, "Pre-cancelled token should cause immediate false return");
            Assert.IsTrue(
                stopwatch.ElapsedMilliseconds < 5000,
                $"Should complete immediately, but took {stopwatch.ElapsedMilliseconds}ms");
        }

        /// <summary>
        /// Verifies that a pre-cancelled token still returns true if the event is already signaled.
        /// </summary>
        [TestMethod]
        public async Task WaitAsync_AlreadySignaledAndCancelled_ReturnsTrue()
        {
            var resetEvent = new AsyncAutoResetEvent(signaled: true);
            using var cts = new CancellationTokenSource();
            cts.Cancel();

            bool result = await resetEvent.WaitAsync(TimeSpan.FromSeconds(30), cts.Token);
            Assert.IsTrue(result, "Already signaled event should return true even with cancelled token");
        }

        /// <summary>
        /// Verifies that <see cref="OrchestrationSessionManager.AbortAllSessions"/> clears all active sessions.
        /// </summary>
        [TestMethod]
        public void AbortAllSessions_ClearsActiveSessions()
        {
            var settings = new AzureStorageOrchestrationServiceSettings();
            var stats = new AzureStorageOrchestrationServiceStats();
            var trackingStore = new Mock<ITrackingStore>();

            using var manager = new OrchestrationSessionManager(
                "testaccount",
                settings,
                stats,
                trackingStore.Object);

            // Use reflection to access the internal sessions dictionary.
            var sessionsField = typeof(OrchestrationSessionManager)
                .GetField("activeOrchestrationSessions", BindingFlags.NonPublic | BindingFlags.Instance);
            var sessions = (Dictionary<string, OrchestrationSession>)sessionsField.GetValue(manager);

            manager.GetStats(out _, out _, out int initialCount);
            Assert.AreEqual(0, initialCount, "Should start with no active sessions");

            sessions["instance1"] = null;
            sessions["instance2"] = null;
            sessions["instance3"] = null;

            manager.GetStats(out _, out _, out int activeCount);
            Assert.AreEqual(3, activeCount, "Should have 3 active sessions");

            manager.AbortAllSessions();

            manager.GetStats(out _, out _, out int afterAbortCount);
            Assert.AreEqual(0, afterAbortCount, "AbortAllSessions should clear all active sessions");
        }

        /// <summary>
        /// Verifies that <see cref="OrchestrationSessionManager.AbortAllSessions"/> is safe to call with no active sessions.
        /// </summary>
        [TestMethod]
        public void AbortAllSessions_NoSessions_DoesNotThrow()
        {
            var settings = new AzureStorageOrchestrationServiceSettings();
            var stats = new AzureStorageOrchestrationServiceStats();
            var trackingStore = new Mock<ITrackingStore>();

            using var manager = new OrchestrationSessionManager(
                "testaccount",
                settings,
                stats,
                trackingStore.Object);

            manager.AbortAllSessions();

            manager.GetStats(out _, out _, out int count);
            Assert.AreEqual(0, count, "Should still have no active sessions");
        }
    }
}
