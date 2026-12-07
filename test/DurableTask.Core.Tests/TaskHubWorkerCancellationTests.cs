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
#if !NET48 // same reason as DispatcherMiddlewareTests: tests that use the emulator are not discoverable on 1ES for net48
namespace DurableTask.Core.Tests
{
    using System;
    using System.Collections.Generic;
    using System.Diagnostics.Tracing;
    using System.Reflection;
    using System.Threading;
    using System.Threading.Tasks;
    using DurableTask.Emulator;
    using DurableTask.Test.Orchestrations;
    using Microsoft.Extensions.Logging;
    using Microsoft.VisualStudio.TestTools.UnitTesting;

    [TestClass]
    public class TaskHubWorkerCancellationTests
    {
        static readonly TimeSpan Timeout = TimeSpan.FromSeconds(30);

        static TaskHubWorker CreateWorker(LocalOrchestrationService service)
        {
            var worker = new TaskHubWorker(service);
            worker
                .AddTaskOrchestrations(typeof(SimplestGreetingsOrchestration))
                .AddTaskActivities(typeof(SimplestGetUserTask), typeof(SimplestSendGreetingTask));
            return worker;
        }

        [TestMethod]
        public async Task StartAsyncWithToken_RunsOrchestration_AndStopAsyncWithTokenStopsWorker()
        {
            var service = new LocalOrchestrationService();
            TaskHubWorker worker = CreateWorker(service);
            var client = new TaskHubClient(service);

            using var cts = new CancellationTokenSource();
            TaskHubWorker started = await worker.StartAsync(cts.Token);

            try
            {
                Assert.AreSame(worker, started);
                OrchestrationInstance instance = await client.CreateOrchestrationInstanceAsync(typeof(SimplestGreetingsOrchestration), null);
                OrchestrationState state = await client.WaitForOrchestrationAsync(instance, Timeout);
                Assert.AreEqual(OrchestrationStatus.Completed, state.OrchestrationStatus);

                await worker.StopAsync(cts.Token);
                // Restart before cleanup to verify that the token-based stop took effect.
                await worker.StartAsync();
            }
            finally
            {
                // Stops the worker when the wait or an assertion above failed; a no-op once it has stopped.
                await worker.StopAsync(true);
            }
        }

        [TestMethod]
        public async Task StartAsyncWithCanceledToken_ThrowsAndLeavesWorkerNotStarted()
        {
            var service = new LocalOrchestrationService();
            TaskHubWorker worker = CreateWorker(service);

            using var cts = new CancellationTokenSource();
            cts.Cancel();
            try
            {
                await worker.StartAsync(cts.Token);
                Assert.Fail("StartAsync should not succeed with a canceled token.");
            }
            catch (OperationCanceledException)
            {
                // Expected. The wait on the start lock may surface it as a TaskCanceledException.
            }

            // Nothing was started, so a plain start succeeds instead of reporting "already started".
            await worker.StartAsync();
            await worker.StopAsync(true);
        }

        [TestMethod]
        public async Task StopAsyncWithCanceledToken_StillStopsTheWorker()
        {
            var service = new LocalOrchestrationService();
            TaskHubWorker worker = CreateWorker(service);
            await worker.StartAsync();

            using var cts = new CancellationTokenSource();
            cts.Cancel();
            await worker.StopAsync(cts.Token);

            // Starting again would throw "Worker is already started" if the stop had been skipped.
            await worker.StartAsync();
            await worker.StopAsync(true);
        }

        /// <summary>
        ///     Forwards every call to the emulator and records StopAsync(bool) arguments.
        ///     When StartGate is set, StartAsync() does not complete until the gate is opened.
        /// </summary>
        public class ServiceSpy : DispatchProxy
        {
            public IOrchestrationService? Inner { get; set; }
            public List<bool> StopCalls { get; } = new List<bool>();
            public TaskCompletionSource<bool>? StartGate { get; set; }
            public TaskCompletionSource<bool> StartEntered { get; } = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

            protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
            {
                if (targetMethod!.Name == nameof(IOrchestrationService.StopAsync) && args?.Length == 1 && args[0] is bool forced)
                {
                    lock (this.StopCalls)
                    {
                        this.StopCalls.Add(forced);
                    }
                }

                if (targetMethod.Name == nameof(IOrchestrationService.StartAsync) && this.StartGate != null)
                {
                    this.StartEntered.TrySetResult(true);
                    return this.StartGate.Task;
                }

                try
                {
                    return targetMethod.Invoke(this.Inner, args);
                }
                catch (TargetInvocationException e) when (e.InnerException != null)
                {
                    throw e.InnerException;
                }
            }

            public static (IOrchestrationService Service, ServiceSpy Spy) Create(LocalOrchestrationService inner)
            {
                IOrchestrationService proxy = Create<IOrchestrationService, ServiceSpy>();
                var spy = (ServiceSpy)(object)proxy;
                spy.Inner = inner;
                return (proxy, spy);
            }
        }

        [TestMethod]
        [DoNotParallelize]
        public async Task StopAsyncWithToken_ForwardsForcedFlagFromToken()
        {
            var (service, spy) = ServiceSpy.Create(new LocalOrchestrationService());
            using var listener = new StoppingEventListener();
            using var loggerFactory = LoggerFactory.Create(builder => { });
            var worker = new TaskHubWorker(service, loggerFactory);
            worker.AddTaskOrchestrations(typeof(SimplestGreetingsOrchestration));

            using var live = new CancellationTokenSource();
            await worker.StartAsync();
            await worker.StopAsync(live.Token);

            using var canceled = new CancellationTokenSource();
            canceled.Cancel();
            await worker.StartAsync();
            await worker.StopAsync(canceled.Token);

            CollectionAssert.AreEqual(new[] { false, true }, spy.StopCalls);
            CollectionAssert.AreEqual(new[] { false, true }, listener.ForcedFlags);
        }

        sealed class StoppingEventListener : EventListener
        {
            public List<bool> ForcedFlags { get; } = new List<bool>();

            protected override void OnEventSourceCreated(EventSource source)
            {
                if (source.Name == "DurableTask-Core")
                {
                    this.EnableEvents(source, EventLevel.Informational);
                }
            }

            protected override void OnEventWritten(EventWrittenEventArgs args)
            {
                if (args.EventSource.Name == "DurableTask-Core" && args.EventId == 12)
                {
                    this.ForcedFlags.Add((bool)args.Payload![0]!);
                }
            }
        }

        [TestMethod]
        public async Task StartAsyncWithToken_CanceledWhileWaitingForStartLock_ThrowsBeforeFirstStartCompletes()
        {
            var (service, spy) = ServiceSpy.Create(new LocalOrchestrationService());
            spy.StartGate = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var worker = new TaskHubWorker(service);
            worker.AddTaskOrchestrations(typeof(SimplestGreetingsOrchestration));

            // The first start holds the start lock while it waits inside the service's StartAsync.
            Task<TaskHubWorker> first = worker.StartAsync();
            await spy.StartEntered.Task.WaitAsync(Timeout);

            using var cts = new CancellationTokenSource();
            Task<TaskHubWorker> second = worker.StartAsync(cts.Token);
            Assert.IsFalse(second.IsCompleted, "The second start should be waiting for the lock.");

            cts.Cancel();
            try
            {
                await second.WaitAsync(Timeout);
                Assert.Fail("The queued start should be canceled.");
            }
            catch (OperationCanceledException)
            {
                // Expected. TaskCanceledException derives from it.
            }

            Assert.IsFalse(first.IsCompleted, "The second start must fail while the first still holds the lock.");

            spy.StartGate.SetResult(true);
            await first.WaitAsync(Timeout);
            await worker.StopAsync(true);
        }

        [TestMethod]
        public async Task StopAsyncWithToken_CanceledDuringDrain_ForcesStopBeforeDrainTimeout()
        {
            var inner = new LocalOrchestrationService();
            var (service, spy) = ServiceSpy.Create(inner);
            var worker = new TaskHubWorker(service);
            var activity = new BlockingActivity();
            worker.AddTaskOrchestrations(typeof(BlockingActivityOrchestration))
                .AddTaskActivities(activity);
            await worker.StartAsync();

            try
            {
                var client = new TaskHubClient(inner);
                await client.CreateOrchestrationInstanceAsync(typeof(BlockingActivityOrchestration), null);
                await activity.Entered.Task.WaitAsync(Timeout);

                // The activity is still running, so a graceful stop has to drain. The deadline fires during that drain.
                using var deadline = new CancellationTokenSource();
                Task stop = worker.StopAsync(deadline.Token);
                await Task.Delay(TimeSpan.FromMilliseconds(200));
                deadline.Cancel();

                // The graceful drain alone waits about 8 seconds; the deadline must end it well before that.
                Task finished = await Task.WhenAny(stop, Task.Delay(TimeSpan.FromSeconds(5)));
                Assert.AreSame(stop, finished, "StopAsync should stop waiting for the activity once the deadline fires.");
                await stop;

                CollectionAssert.AreEqual(new[] { true }, spy.StopCalls);
            }
            finally
            {
                activity.Release.TrySetResult(true);
                // Stops the worker when an assertion above failed; a no-op once it has stopped.
                await worker.StopAsync(true);
            }
        }

        public sealed class BlockingActivityOrchestration : TaskOrchestration<string, string>
        {
            public override Task<string> RunTask(OrchestrationContext context, string input)
            {
                return context.ScheduleTask<string>(typeof(BlockingActivity), input);
            }
        }

        public sealed class BlockingActivity : TaskActivity<string, string>
        {
            public readonly TaskCompletionSource<bool> Entered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            public readonly TaskCompletionSource<bool> Release = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

            protected override string Execute(TaskContext context, string input)
            {
                Entered.TrySetResult(true);
                Release.Task.Wait();
                return input;
            }
        }
    }
}
#endif
