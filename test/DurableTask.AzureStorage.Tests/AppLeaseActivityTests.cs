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
    using Azure.Data.Tables;
    using Azure.Storage.Blobs;
    using Azure.Storage.Blobs.Models;
    using Azure.Storage.Blobs.Specialized;
    using DurableTask.AzureStorage.Partitioning;
    using DurableTask.Core;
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
                await TestHelpers.EnqueueActivityAsync(owner, "activity");

                using (var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(1)))
                {
                    TaskActivityWorkItem passiveWorkItem = await passive.LockNextTaskActivityWorkItem(
                        TestTimeout,
                        cancellation.Token);
                    Assert.IsNull(passiveWorkItem);
                }

                TaskActivityWorkItem ownerWorkItem = await TestHelpers.LockActivityAsync(owner, TestTimeout);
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
                await TestHelpers.EnqueueActivityAsync(worker1, "activity-1");
                await TestHelpers.EnqueueActivityAsync(worker1, "activity-2");

                TaskActivityWorkItem[] workItems = await Task.WhenAll(
                    TestHelpers.LockActivityAsync(worker1, TestTimeout),
                    TestHelpers.LockActivityAsync(worker2, TestTimeout));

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
                await TestHelpers.EnqueueActivityAsync(worker1, "activity-1");
                await TestHelpers.EnqueueActivityAsync(worker1, "activity-2");

                TaskActivityWorkItem[] workItems = await Task.WhenAll(
                    TestHelpers.LockActivityAsync(worker1, TestTimeout),
                    TestHelpers.LockActivityAsync(worker2, TestTimeout));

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

                await TestHelpers.EnqueueActivityAsync(service, "received-after-loss");
                TaskActivityWorkItem workItem = await WithTimeoutAsync(pendingReceive);
                Assert.IsNotNull(
                    workItem,
                    "A receive that started while owned may admit a message after ownership is lost.");
                await service.AbandonTaskActivityWorkItemAsync(workItem);

                await TestHelpers.EnqueueActivityAsync(service, "blocked-next-receive");
                using (var cancellation = new CancellationTokenSource(TimeSpan.FromMilliseconds(250)))
                {
                    TaskActivityWorkItem blockedWorkItem =
                        await service.LockNextTaskActivityWorkItem(TestTimeout, cancellation.Token);
                    Assert.IsNull(blockedWorkItem, "The next receive must wait while ownership is closed.");
                }

                GetAppLeaseManager(service).SetActivityOwnership(ownsLease: true);
                TaskActivityWorkItem recoveredWorkItem = await TestHelpers.LockActivityAsync(service, TestTimeout);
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
                await TestHelpers.EnqueueActivityAsync(owner, "in-flight");

                TaskActivityWorkItem inFlightWorkItem = await TestHelpers.LockActivityAsync(owner, TestTimeout);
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
                Task acquisition = TestHelpers.GetField<Task>(GetAppLeaseManager(passive), "acquireTask");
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
        public async Task Drain_StopsRenewingAnOwnedAppLease()
        {
            string taskHubName = GetTaskHubName();
            Guid migrationId = Guid.NewGuid();
            AzureStorageOrchestrationServiceSettings settings = CreateSettings(taskHubName, "PrimaryApp", useAppLease: true);
            settings.AppLeaseOptions.RenewInterval = TimeSpan.FromMinutes(5);
            AzureStorageOrchestrationService owner = new(settings, migrationId);
            await TestHelpers.CreateMigrationControlAsync(settings, migrationId);
            try
            {
                // 1. Wait until the worker owns the lease and is renewing it.
                await owner.StartAsync();
                await WaitForOwnerAsync(owner);
                AppLeaseManager manager = GetAppLeaseManager(owner);
                await TestHelpers.WaitFor(() => TestHelpers.GetField<Task>(manager, "renewTask") != null, TestTimeout);
                Task acquisition = TestHelpers.GetField<Task>(manager, "acquireTask");
                Task renewal = TestHelpers.GetField<Task>(manager, "renewTask");
                Assert.IsFalse(renewal.IsCompleted);
                Assert.IsTrue(TestHelpers.GetField<bool>(manager, "isLeaseOwner"));
                Assert.IsTrue(TestHelpers.GetField<bool>(manager, "hasActivityOwnership"));

                // 2. Drain must end renewal before we stop the worker.
                await TestHelpers.BeginMigrationDrainAsync(settings, migrationId);
                await TestHelpers.WaitFor(() => renewal.IsCompleted && acquisition.IsCompleted, TestTimeout);
                await Task.WhenAll(renewal, acquisition);
                Assert.IsTrue(owner.IsMigrationEnding);
                Assert.IsFalse(TestHelpers.GetField<bool>(manager, "isLeaseOwner"));
                Assert.IsFalse(TestHelpers.GetField<bool>(manager, "hasActivityOwnership"));
            }
            finally
            {
                await StopAsync(owner);
                using AzureStorageOrchestrationService cleanup = new(settings);
                await DeleteAndDisposeAsync(taskHubName, cleanup, owner);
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

        static async Task WaitForOwnerAsync(AzureStorageOrchestrationService service)
        {
            await TestHelpers.WaitFor(
                () => service.OwnedControlQueues.Any(),
                TestTimeout);
        }

        static AppLeaseManager GetAppLeaseManager(AzureStorageOrchestrationService service)
        {
            return TestHelpers.GetField<AppLeaseManager>(service, "appLeaseManager");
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
                    var appLeaseContainer = new BlobContainerClient(
                        TestHelpers.GetTestStorageAccountConnectionString(),
                        taskHubName.ToLowerInvariant() + "-applease");
                    if (await appLeaseContainer.ExistsAsync())
                    {
                        BlobContainerProperties properties =
                            (await appLeaseContainer.GetPropertiesAsync()).Value;
                        if (properties.LeaseStatus == LeaseStatus.Locked)
                        {
                            await appLeaseContainer
                                .GetBlobLeaseClient()
                                .BreakAsync(TimeSpan.Zero);
                        }
                    }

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
