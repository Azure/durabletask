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
    using System.Reflection;
    using System.Threading;
    using System.Threading.Tasks;
    using Azure.Core;
    using Azure.Core.Pipeline;
    using Azure.Data.Tables;
    using Azure.Storage.Blobs;
    using DurableTask.AzureStorage.Messaging;
    using DurableTask.AzureStorage.Partitioning;
    using DurableTask.Core;
    using DurableTask.Core.History;
    using Microsoft.VisualStudio.TestTools.UnitTesting;

    [TestClass]
    [DoNotParallelize]
    public class AppLeaseActivityTests
    {
        static readonly TimeSpan TestTimeout = TimeSpan.FromSeconds(15);

        [TestMethod]
        public async Task DifferentAppCannotDequeueActivityWhilePassive()
        {
            string taskHubName = GetTaskHubName();
            AzureStorageOrchestrationService owner = CreateService(taskHubName, "PrimaryApp", useAppLease: true);
            AzureStorageOrchestrationService passive = CreateService(taskHubName, "SecondaryApp", useAppLease: true);

            try
            {
                await owner.CreateAsync();
                await owner.StartAsync();
                await WaitForOwnerAsync(owner);
                await passive.StartAsync();
                await EnqueueActivityAsync(owner, "activity");

                using (var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(1)))
                {
                    TaskActivityWorkItem passiveWorkItem = await passive.LockNextTaskActivityWorkItem(
                        TestTimeout,
                        cancellation.Token);
                    Assert.IsNull(passiveWorkItem);
                }

                TaskActivityWorkItem ownerWorkItem = await LockActivityAsync(owner);
                Assert.IsNotNull(ownerWorkItem);
                await owner.AbandonTaskActivityWorkItemAsync(ownerWorkItem);
            }
            finally
            {
                await StopAsync(passive);
                await StopAsync(owner);
                await DeleteAndDisposeAsync(taskHubName, owner, passive, owner);
            }
        }

        [TestMethod]
        public async Task SameAppWorkersCanDequeueActivitiesConcurrently()
        {
            string taskHubName = GetTaskHubName();
            AzureStorageOrchestrationService worker1 = CreateService(taskHubName, "SharedApp", useAppLease: true);
            AzureStorageOrchestrationService worker2 = CreateService(taskHubName, "SharedApp", useAppLease: true);

            try
            {
                await worker1.CreateAsync();
                await worker1.StartAsync();
                await WaitForOwnerAsync(worker1);
                await worker2.StartAsync();
                await EnqueueActivityAsync(worker1, "activity-1");
                await EnqueueActivityAsync(worker1, "activity-2");

                TaskActivityWorkItem[] workItems = await Task.WhenAll(
                    LockActivityAsync(worker1),
                    LockActivityAsync(worker2));

                Assert.IsNotNull(workItems[0]);
                Assert.IsNotNull(workItems[1]);
                Assert.AreNotEqual(workItems[0].Id, workItems[1].Id);

                await worker1.AbandonTaskActivityWorkItemAsync(workItems[0]);
                await worker2.AbandonTaskActivityWorkItemAsync(workItems[1]);
            }
            finally
            {
                await StopAsync(worker2);
                await StopAsync(worker1);
                await DeleteAndDisposeAsync(taskHubName, worker1, worker2, worker1);
            }
        }

        [TestMethod]
        public async Task AppLeaseDisabledAllowsDifferentAppsToDequeueActivities()
        {
            string taskHubName = GetTaskHubName();
            AzureStorageOrchestrationService worker1 = CreateService(taskHubName, "App1", useAppLease: false);
            AzureStorageOrchestrationService worker2 = CreateService(taskHubName, "App2", useAppLease: false);

            try
            {
                await worker1.CreateAsync();
                await worker1.StartAsync();
                await worker2.StartAsync();
                await EnqueueActivityAsync(worker1, "activity-1");
                await EnqueueActivityAsync(worker1, "activity-2");

                TaskActivityWorkItem[] workItems = await Task.WhenAll(
                    LockActivityAsync(worker1),
                    LockActivityAsync(worker2));

                Assert.IsNotNull(workItems[0]);
                Assert.IsNotNull(workItems[1]);

                await worker1.AbandonTaskActivityWorkItemAsync(workItems[0]);
                await worker2.AbandonTaskActivityWorkItemAsync(workItems[1]);
            }
            finally
            {
                await StopAsync(worker2);
                await StopAsync(worker1);
                await DeleteAndDisposeAsync(taskHubName, worker1, worker2, worker1);
            }
        }

        [TestMethod]
        public async Task OwnershipLossDoesNotCancelPendingReceive()
        {
            string taskHubName = GetTaskHubName();
            AzureStorageOrchestrationService service =
                CreateService(taskHubName, "PrimaryApp", useAppLease: true);

            try
            {
                await service.CreateAsync();
                await service.StartAsync();
                await WaitForOwnerAsync(service);

                Task<TaskActivityWorkItem> pendingReceive =
                    service.LockNextTaskActivityWorkItem(TestTimeout, CancellationToken.None);
                Assert.IsFalse(pendingReceive.IsCompleted);

                GetAppLeaseManager(service).SetActivityOwnership(ownsLease: false);

                Task completionAfterLoss = await Task.WhenAny(
                    pendingReceive,
                    Task.Delay(TimeSpan.FromMilliseconds(500)));
                Assert.AreNotSame(
                    pendingReceive,
                    completionAfterLoss,
                    "Ownership loss alone must not cancel a receive that already started.");

                await EnqueueActivityAsync(service, "received-after-loss");
                TaskActivityWorkItem workItem = await WithTimeoutAsync(pendingReceive);
                Assert.IsNotNull(
                    workItem,
                    "A receive that started while owned may admit a message after ownership is lost.");
                await service.AbandonTaskActivityWorkItemAsync(workItem);

                await EnqueueActivityAsync(service, "blocked-next-receive");
                using (var cancellation = new CancellationTokenSource(TimeSpan.FromMilliseconds(250)))
                {
                    TaskActivityWorkItem blockedWorkItem =
                        await service.LockNextTaskActivityWorkItem(TestTimeout, cancellation.Token);
                    Assert.IsNull(blockedWorkItem, "The next receive must wait while ownership is closed.");
                }

                GetAppLeaseManager(service).SetActivityOwnership(ownsLease: true);
                TaskActivityWorkItem recoveredWorkItem = await LockActivityAsync(service);
                Assert.IsNotNull(recoveredWorkItem);
                await service.AbandonTaskActivityWorkItemAsync(recoveredWorkItem);
            }
            finally
            {
                await StopAsync(service);
                await DeleteAndDisposeAsync(taskHubName, service, service);
            }
        }

        [TestMethod]
        public async Task ClosingGateDoesNotCancelDispatchedActivity()
        {
            string taskHubName = GetTaskHubName();
            AzureStorageOrchestrationService owner =
                CreateService(taskHubName, "PrimaryApp", useAppLease: true);
            AzureStorageOrchestrationService cleanupOwner = owner;

            try
            {
                await owner.CreateAsync();
                await owner.StartAsync();
                await WaitForOwnerAsync(owner);
                await EnqueueActivityAsync(owner, "in-flight");

                TaskActivityWorkItem inFlightWorkItem = await LockActivityAsync(owner);
                await owner.StopAsync(isForced: true);

                TaskActivityWorkItem renewedWorkItem =
                    await owner.RenewTaskActivityWorkItemLockAsync(inFlightWorkItem);
                Assert.IsTrue(renewedWorkItem.LockedUntilUtc > DateTime.UtcNow);

                await owner.AbandonTaskActivityWorkItemAsync(inFlightWorkItem);
                owner = null;
            }
            finally
            {
                await StopAsync(owner);
                await DeleteAndDisposeAsync(taskHubName, cleanupOwner, cleanupOwner);
            }
        }

        [TestMethod]
        public async Task Drain_StopsWaitingForAnotherAppsLease()
        {
            string taskHubName = GetTaskHubName();
            Guid migrationId = Guid.NewGuid();
            AzureStorageOrchestrationServiceSettings settings = CreateSettings(taskHubName, "SecondaryApp", useAppLease: true);
            settings.AppLeaseOptions.AcquireInterval = TimeSpan.FromMinutes(5);
            AzureStorageOrchestrationService owner = CreateService(taskHubName, "PrimaryApp", useAppLease: true);
            AzureStorageOrchestrationService passive = new(settings, migrationId);
            await TestHelpers.CreateMigrationControlAsync(settings, migrationId);
            try
            {
                // 1. Keep the lease on another app while this worker tries to acquire it.
                await owner.CreateAsync();
                await owner.StartAsync();
                await WaitForOwnerAsync(owner);
                await passive.StartAsync();
                Task acquisition = GetField<Task>(GetAppLeaseManager(passive), "acquireTask");
                Assert.IsFalse(acquisition.IsCompleted);

                // 2. Drain must stop acquisition before the worker shuts down.
                await TestHelpers.BeginMigrationDrainAsync(settings, migrationId);
                await TestHelpers.WaitFor(() => acquisition.IsCompleted, TestTimeout);
                await acquisition;
                Assert.IsTrue(passive.IsMigrationEnding);
                Assert.IsFalse(passive.OwnedControlQueues.Any());
            }
            finally
            {
                await StopAsync(passive);
                await StopAsync(owner);
                await DeleteAndDisposeAsync(taskHubName, owner, passive, owner);
                TableClient control = new(TestHelpers.GetTestStorageAccountConnectionString(), taskHubName + "MigrationCtrl");
                await control.DeleteAsync();
            }
        }

        [TestMethod]
        public async Task PassiveWaitHonorsCallerCancellationAndServiceShutdown()
        {
            string taskHubName = GetTaskHubName();
            AzureStorageOrchestrationService owner = CreateService(taskHubName, "PrimaryApp", useAppLease: true);
            AzureStorageOrchestrationService passive = CreateService(taskHubName, "SecondaryApp", useAppLease: true);
            AzureStorageOrchestrationService cleanupPassive = passive;

            try
            {
                await owner.CreateAsync();
                await owner.StartAsync();
                await WaitForOwnerAsync(owner);
                await passive.StartAsync();

                using (var cancellation = new CancellationTokenSource())
                {
                    Task<TaskActivityWorkItem> canceledPoll = passive.LockNextTaskActivityWorkItem(
                        TestTimeout,
                        cancellation.Token);
                    cancellation.Cancel();
                    Assert.IsNull(await WithTimeoutAsync(canceledPoll));
                }

                Task<TaskActivityWorkItem> shutdownPoll = passive.LockNextTaskActivityWorkItem(
                    TestTimeout,
                    CancellationToken.None);
                await passive.StopAsync(isForced: true);
                Assert.IsNull(await WithTimeoutAsync(shutdownPoll));
                passive = null;
            }
            finally
            {
                await StopAsync(passive);
                await StopAsync(owner);
                await DeleteAndDisposeAsync(taskHubName, owner, cleanupPassive, owner);
            }
        }

        [TestMethod]
        public async Task CanceledAcquisitionDoesNotSkipTheNextAppSwitch()
        {
            string taskHubName = GetTaskHubName();
            AzureStorageOrchestrationServiceSettings settings = CreateSettings(taskHubName, "SecondaryApp", useAppLease: true);
            PausedLeaseAcquisition acquisition = new();
            BlobClientOptions options = new();
            options.AddPolicy(acquisition, HttpPipelinePosition.PerCall);
            settings.StorageAccountClientProvider = new StorageAccountClientProvider(
                StorageServiceClientProvider.ForBlob(TestHelpers.GetTestStorageAccountConnectionString(), options),
                settings.StorageAccountClientProvider.Queue,
                settings.StorageAccountClientProvider.Table);
            AzureStorageOrchestrationService service = new(settings);
            AzureStorageOrchestrationService owner = null;

            try
            {
                // 1. Stop the worker before it sees that the lease was granted.
                await service.StartAsync();
                await WithTimeoutAsync(acquisition.Granted.Task);
                AppLeaseManager manager = GetAppLeaseManager(service);
                CancellationToken starter = GetField<CancellationTokenSource>(manager, "starterTokenSource").Token;
                Task stop = StopAsync(service);
                await TestHelpers.WaitFor(() => starter.IsCancellationRequested, TestTimeout);
                acquisition.Resume.SetResult(true);
                await stop;

                // 2. Another app takes the lease before we request a switch.
                await TestHelpers.BreakAppLeaseAsync(taskHubName);
                owner = CreateService(taskHubName, "PrimaryApp", useAppLease: true);
                await owner.StartAsync();
                await WaitForOwnerAsync(owner);

                // 3. The switch must actually give this worker the lease.
                await service.ForceChangeAppLeaseAsync();
                using CancellationTokenSource timeout = new(TestTimeout);
                await manager.WaitForActivityOwnershipAsync(timeout.Token);
            }
            finally
            {
                acquisition.Resume.TrySetResult(true);
                await StopAsync(service);
                await StopAsync(owner);
                await DeleteAndDisposeAsync(taskHubName, service, service, owner);
            }
        }

        [TestMethod]
        public async Task StopWaitsForRenewalStartedByAnAppSwitch()
        {
            string taskHubName = GetTaskHubName();
            AzureStorageOrchestrationService owner = CreateService(taskHubName, "PrimaryApp", useAppLease: true);
            AzureStorageOrchestrationService passive = CreateService(taskHubName, "SecondaryApp", useAppLease: true);

            try
            {
                // 1. Stop the passive worker while the other app holds the lease.
                await owner.StartAsync();
                await WaitForOwnerAsync(owner);
                await passive.StartAsync();
                await StopAsync(passive);

                // 2. The switch starts renewal without another call to StartAsync.
                await passive.ForceChangeAppLeaseAsync();
                AppLeaseManager manager = GetAppLeaseManager(passive);
                await TestHelpers.WaitFor(() => GetField<Task>(manager, "renewTask") != null, TestTimeout);
                Task renewal = GetField<Task>(manager, "renewTask");
                Assert.IsFalse(renewal.IsCompleted);

                // 3. Stop must wait for the renewer to exit.
                await StopAsync(passive);
                Assert.IsTrue(renewal.IsCompleted, "The app was still renewing its lease after shutdown.");
                await renewal;
            }
            finally
            {
                await StopAsync(passive);
                await StopAsync(owner);
                await DeleteAndDisposeAsync(taskHubName, owner, passive, owner);
            }
        }

        sealed class PausedLeaseAcquisition : HttpPipelinePolicy
        {
            public TaskCompletionSource<bool> Granted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public TaskCompletionSource<bool> Resume { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public override void Process(HttpMessage message, ReadOnlyMemory<HttpPipelinePolicy> pipeline)
                => ProcessNext(message, pipeline);

            public override async ValueTask ProcessAsync(HttpMessage message, ReadOnlyMemory<HttpPipelinePolicy> pipeline)
            {
                await ProcessNextAsync(message, pipeline);
                if (!message.Response.IsError &&
                    message.Request.Uri.Path.EndsWith("-applease", StringComparison.Ordinal) &&
                    message.Request.Headers.TryGetValue("x-ms-lease-action", out string action) &&
                    action == "acquire")
                {
                    this.Granted.TrySetResult(true);
                    await this.Resume.Task;
                }
            }
        }

        static AzureStorageOrchestrationService CreateService(
            string taskHubName,
            string appName,
            bool useAppLease)
        {
            return new AzureStorageOrchestrationService(
                CreateSettings(taskHubName, appName, useAppLease));
        }

        static AzureStorageOrchestrationServiceSettings CreateSettings(
            string taskHubName,
            string appName,
            bool useAppLease)
        {
            return new AzureStorageOrchestrationServiceSettings
            {
                AppName = appName,
                AppLeaseOptions = new AppLeaseOptions
                {
                    AcquireInterval = TimeSpan.FromMilliseconds(200),
                    LeaseInterval = TimeSpan.FromSeconds(15),
                    RenewInterval = TimeSpan.FromMilliseconds(200),
                },
                MaxQueuePollingInterval = TimeSpan.FromMilliseconds(50),
                PartitionCount = 1,
                StorageAccountClientProvider = new StorageAccountClientProvider(
                    TestHelpers.GetTestStorageAccountConnectionString()),
                TaskHubName = taskHubName,
                UseAppLease = useAppLease,
                WorkerId = Guid.NewGuid().ToString("N"),
            };
        }

        static string GetTaskHubName()
        {
            return "activitygate" + Guid.NewGuid().ToString("N").Substring(0, 12);
        }

        static async Task EnqueueActivityAsync(
            AzureStorageOrchestrationService service,
            string activityName)
        {
            var instance = new OrchestrationInstance
            {
                ExecutionId = Guid.NewGuid().ToString("N"),
                InstanceId = Guid.NewGuid().ToString("N"),
            };

            await service.WorkItemQueue.AddMessageAsync(
                new TaskMessage
                {
                    Event = new TaskScheduledEvent(0, activityName),
                    OrchestrationInstance = instance,
                },
                instance);
        }

        static async Task WaitForOwnerAsync(AzureStorageOrchestrationService service)
        {
            await TestHelpers.WaitFor(
                () => service.OwnedControlQueues.Any(),
                TestTimeout);
        }

        static AppLeaseManager GetAppLeaseManager(AzureStorageOrchestrationService service)
        {
            return GetField<AppLeaseManager>(service, "appLeaseManager");
        }

        static T GetField<T>(object instance, string name)
        {
            FieldInfo field = instance.GetType().GetField(name, BindingFlags.Instance | BindingFlags.NonPublic);
            Assert.IsNotNull(field);
            return (T)field.GetValue(instance);
        }

        static async Task<TaskActivityWorkItem> LockActivityAsync(
            AzureStorageOrchestrationService service)
        {
            using (var cancellation = new CancellationTokenSource(TestTimeout))
            {
                return await service.LockNextTaskActivityWorkItem(
                    TestTimeout,
                    cancellation.Token);
            }
        }

        static async Task<T> WithTimeoutAsync<T>(Task<T> task)
        {
            Task completedTask = await Task.WhenAny(task, Task.Delay(TestTimeout));
            Assert.AreSame(task, completedTask, "The operation did not complete before the test timeout.");
            return await task;
        }

        static async Task StopAsync(AzureStorageOrchestrationService service)
        {
            if (service != null)
            {
                Task stopTask = service.StopAsync(isForced: true);
                Task completedTask = await Task.WhenAny(stopTask, Task.Delay(TestTimeout));
                Assert.AreSame(stopTask, completedTask, "Service shutdown did not complete before the test timeout.");
                await stopTask;
            }
        }

        static async Task DeleteAndDisposeAsync(
            string taskHubName,
            AzureStorageOrchestrationService hubService,
            params AzureStorageOrchestrationService[] services)
        {
            try
            {
                if (hubService != null)
                {
                    await TestHelpers.BreakAppLeaseAsync(taskHubName);
                    await hubService.DeleteAsync();
                }
            }
            finally
            {
                foreach (AzureStorageOrchestrationService service in services)
                {
                    service?.Dispose();
                }
            }
        }

    }
}
