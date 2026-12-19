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
namespace DurableTask.AzureStorage.Tests
{
    using System;
    using System.Collections.Generic;
    using System.Globalization;
    using System.IO;
    using System.Linq;
    using System.Net;
    using System.Net.Http;
    using System.Security.Cryptography;
    using System.Text;
    using System.Threading;
    using System.Threading.Tasks;
    using System.Xml.Linq;
    using Azure;
    using Azure.Core;
    using Azure.Core.Pipeline;
    using Azure.Data.Tables;
    using Azure.Storage;
    using Azure.Storage.Blobs;
    using Azure.Storage.Blobs.Models;
    using Azure.Storage.Queues;
    using DurableTask.AzureStorage.Http;
    using DurableTask.AzureStorage.Storage;
    using Microsoft.VisualStudio.TestTools.UnitTesting;
    using Newtonsoft.Json.Linq;

    [TestClass]
    public class MigrationSasManagerTests
    {
        [DataTestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task Renewal_UpdatesCachedCredentialsUsingStorageTime(bool sharedKey)
        {
            // 1. Issue credentials from the prepared control row.
            using StorageResponses storage = new(sharedKey);
            MigrationSasManager manager = storage.CreateManager();
            await manager.RefreshAsync(default);
            (char Service, string Resource)[] resources = { ('b', "payloads"), ('q', "testhub-control-00"), ('t', "TestHubHistory") };
            AzureSasCredential[] credentials = resources.Select(resource => manager.GetCredential(resource.Service, resource.Resource)).ToArray();
            string[] original = credentials.Select(credential => credential.Signature).ToArray();
            Assert.AreEqual(storage.ServerTime.AddSeconds(15), storage.Expiry);
            Assert.AreEqual(sharedKey ? 0 : 3, storage.KeyRequests);
            Assert.AreNotSame(credentials[1], manager.GetCredential('q', "testhub-control-01"));

            // 2. Renew without replacing cached credential objects or fetching new keys.
            storage.ServerTime = storage.ServerTime.AddSeconds(5);
            await manager.RefreshAsync(default);
            for (int index = 0; index < resources.Length; index++)
            {
                (char service, string resource) = resources[index];
                Assert.AreSame(credentials[index], manager.GetCredential(service, resource));
                Assert.AreNotEqual(original[index], credentials[index].Signature);
                Dictionary<string, string> query = Query(credentials[index].Signature);
                Assert.AreEqual(storage.ServerTime.AddSeconds(15), DateTimeOffset.Parse(query["se"], CultureInfo.InvariantCulture));
                Assert.IsFalse(string.IsNullOrEmpty(query["sig"]));
                if (!sharedKey)
                {
                    Assert.AreEqual("https", query["spr"]);
                    Assert.AreEqual(service.ToString(), query["sks"]);
                    Assert.AreEqual(query["skt"], query["st"]);
                }
            }
            Assert.AreEqual(sharedKey ? 0 : 3, storage.KeyRequests);
            Dictionary<string, string> tableQuery = Query(credentials[2].Signature);
            if (sharedKey)
            {
                Assert.AreEqual("t", tableQuery["ss"]);
                Assert.AreEqual("co", tableQuery["srt"]);
            }
            else
            {
                Assert.AreEqual("TestHubHistory", tableQuery["tn"]);
            }
        }

        [DataTestMethod]
        [DataRow(3, false)]
        [DataRow(4, true)]
        [DataRow(9, true)]
        public async Task Renewal_UsesTheElevenSecondMargin(int elapsedSeconds, bool renew)
        {
            // 1. Publish the first deadline, then advance the Storage clock.
            using StorageResponses storage = new();
            MigrationSasManager manager = storage.CreateManager();
            await manager.RefreshAsync(default);
            DateTimeOffset expiry = storage.Expiry;
            int writes = storage.GateWrites;
            storage.ServerTime = storage.ServerTime.AddSeconds(elapsedSeconds);

            // 2. Renew only when eleven seconds or less remain.
            await manager.RefreshAsync(default);
            Assert.AreEqual(writes + (renew ? 1 : 0), storage.GateWrites);
            Assert.AreEqual(renew ? storage.ServerTime.AddSeconds(15) : expiry, storage.Expiry);
        }

        [DataTestMethod]
        [DataRow(true)]
        [DataRow(false)]
        public async Task Renewal_RechecksTheGateAfterLosingAnEtagRace(bool ending)
        {
            // 1. Another host changes the row after renewal reads it.
            using StorageResponses storage = new();
            MigrationSasManager manager = storage.CreateManager();
            await manager.RefreshAsync(default);
            DateTimeOffset originalExpiry = storage.Expiry;
            int writes = storage.GateWrites;
            storage.ServerTime = storage.ServerTime.AddSeconds(5);
            storage.BeforeWrite = async () =>
            {
                AzureStorageMigration.Gate gate = (await storage.Control.ReadAsync(default, storage.MigrationId))!;
                gate.IsMigrationEnding = ending;
                if (!ending)
                {
                    gate.AccessExpiresAt = storage.ServerTime.AddSeconds(30);
                }
                Assert.IsTrue(await storage.Control.TryUpdateAsync(gate, default));
            };

            // 2. The stale write loses; the latest row determines access and expiry.
            await manager.RefreshAsync(default);
            Assert.AreEqual(1, storage.Conflicts);
            Assert.AreEqual(writes + 1, storage.GateWrites);
            Assert.AreEqual(ending ? originalExpiry : storage.ServerTime.AddSeconds(30), storage.Expiry);
            Assert.AreEqual(ending, manager.IsMigrationEnding);
            if (ending)
            {
                Assert.ThrowsException<OrchestrationServiceUnavailableException>(() => manager.EnsureAccess());
                Assert.ThrowsException<OrchestrationServiceUnavailableException>(() => manager.GetCredential('q', "queue"));
            }
            else
            {
                Assert.AreEqual(storage.Expiry, DateTimeOffset.Parse(Query(manager.GetCredential('q', "queue").Signature)["se"], CultureInfo.InvariantCulture));
            }
        }

        [DataTestMethod]
        [DataRow(true)]
        [DataRow(false)]
        public async Task Refresh_ObservesDrainBeforeStartupOrDuringKeyAcquisition(bool beforeStartup)
        {
            // 1. Close the row before startup or while a key request is in flight.
            using StorageResponses storage = new();
            MigrationSasManager manager = storage.CreateManager();
            if (beforeStartup)
            {
                await storage.EndAsync();
            }
            else
            {
                storage.BeforeKey = _ => storage.EndAsync();
            }

            // 2. No deadline is published, and ending is reported only once.
            await manager.RefreshAsync(default);
            await manager.RefreshAsync(default);
            Assert.IsTrue(manager.IsMigrationEnding);
            Assert.AreEqual(1, storage.EndingCalls);
            Assert.AreEqual(1, storage.GateWrites);
            Assert.AreEqual(DateTimeOffset.FromUnixTimeSeconds(0), storage.Expiry);
            Assert.AreEqual(beforeStartup ? 0 : 3, storage.KeyRequests);
            Assert.ThrowsException<OrchestrationServiceUnavailableException>(() => manager.EnsureAccess());
        }

        [DataTestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task Refresh_MissingGateDoesNotCreateOrRenewIt(bool initialized)
        {
            // 1. Remove the row before startup or after credentials have been issued.
            using StorageResponses storage = new();
            MigrationSasManager manager = storage.CreateManager();
            if (initialized)
            {
                await manager.RefreshAsync(default);
            }
            int writes = storage.GateWrites;
            storage.Row = null;

            // 2. Renewal fails without recreating the deleted row.
            await Assert.ThrowsExceptionAsync<InvalidOperationException>(() => manager.RefreshAsync(default));
            Assert.IsNull(storage.Row);
            Assert.AreEqual(writes, storage.GateWrites);
            Assert.AreEqual(initialized ? 3 : 0, storage.KeyRequests);
        }

        [DataTestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task Refresh_FailureDoesNotExtendCredentialsAndCanBeRetried(bool failKey)
        {
            // 1. Fail a renewal after the original credentials have been issued.
            using StorageResponses storage = new();
            MigrationSasManager manager = storage.CreateManager();
            await manager.RefreshAsync(default);
            AzureSasCredential credential = manager.GetCredential('q', "queue");
            string signature = credential.Signature;
            DateTimeOffset expiry = storage.Expiry;
            storage.ServerTime = failKey ? storage.ServerTime.AddHours(24) : storage.ServerTime.AddSeconds(5);
            storage.FailKeys = failKey;
            storage.FailReads = !failKey;
            await Assert.ThrowsExceptionAsync<RequestFailedException>(() => manager.RefreshAsync(default));
            Assert.AreEqual(expiry, storage.Expiry);
            Assert.AreEqual(signature, credential.Signature);

            // 2. Retry with healthy storage and update the same credential.
            storage.FailReads = storage.FailKeys = false;
            await manager.RefreshAsync(default);
            Assert.AreSame(credential, manager.GetCredential('q', "queue"));
            Assert.AreEqual(storage.ServerTime.AddSeconds(15), storage.Expiry);
            Assert.AreNotEqual(signature, credential.Signature);
        }

        [TestMethod]
        public async Task Refresh_RereadsStorageTimeAfterSlowKeyAcquisition()
        {
            // 1. Advance Storage's clock while fetching a delegation key.
            using StorageResponses storage = new();
            MigrationSasManager manager = storage.CreateManager();
            storage.BeforeKey = _ =>
            {
                storage.ServerTime = storage.ServerTime.AddMinutes(1);
                return Task.CompletedTask;
            };

            // 2. Use a fresh gate read instead of publishing an already expired deadline.
            await manager.RefreshAsync(default);
            Assert.AreEqual(storage.ServerTime.AddSeconds(15), storage.Expiry);
            Assert.AreEqual(1, storage.GateWrites);
            Assert.AreEqual(3, storage.KeyRequests);
        }

        [DataTestMethod]
        [DataRow(false)]
        [DataRow(true)]
        [Timeout(60000)]
        public async Task Refresh_RereadsStorageTimeAfterDelayedGateOperation(bool delayWrite)
        {
            // 1. Delay a gate read or write beyond the SAS lifetime.
            using StorageResponses storage = new(sharedKey: true);
            MigrationSasManager manager = storage.CreateManager();
            TimeSpan delay = MigrationSasManager.SasLifetime + TimeSpan.FromSeconds(1);
            async Task DelayResponseAsync(CancellationToken token)
            {
                await Task.Delay(delay, token);
                storage.ServerTime += delay;
            }
            if (delayWrite)
            {
                storage.BeforeWrite = () => DelayResponseAsync(default);
            }
            else
            {
                storage.AfterRead = DelayResponseAsync;
            }

            // 2. Retry before returning credentials with an expired deadline.
            await manager.RefreshAsync(default);
            Assert.AreEqual(2, storage.GateWrites);
            Assert.AreEqual(storage.ServerTime + MigrationSasManager.SasLifetime, storage.Expiry);
            AzureSasCredential credential = manager.GetCredential('q', "queue");
            Assert.AreEqual(storage.Expiry, DateTimeOffset.Parse(Query(credential.Signature)["se"], CultureInfo.InvariantCulture));
        }

        [TestMethod]
        [Timeout(10000)]
        public async Task Refresh_CanceledWaiterDoesNotCancelTheCurrentRefresh()
        {
            // 1. Hold the first refresh in key acquisition.
            using StorageResponses storage = new();
            MigrationSasManager manager = storage.CreateManager();
            TaskCompletionSource<bool> started = new(TaskCreationOptions.RunContinuationsAsynchronously);
            TaskCompletionSource<bool> release = new(TaskCreationOptions.RunContinuationsAsynchronously);
            storage.BeforeKey = async _ => { started.SetResult(true); await release.Task; };
            Task first = manager.RefreshAsync(default);
            await started.Task;
            try
            {
                // 2. Cancel a second caller while it waits for the first refresh.
                using CancellationTokenSource cancellation = new();
                Task second = manager.RefreshAsync(cancellation.Token);
                cancellation.Cancel();
                await AssertCanceledAsync(second);
                Assert.IsFalse(first.IsCompleted);
            }
            finally
            {
                release.TrySetResult(true);
                await first;
            }
            Assert.AreEqual(1, storage.GateWrites);
            Assert.AreEqual(3, storage.KeyRequests);
        }

        [TestMethod]
        [Timeout(10000)]
        public async Task Refresh_CancellationDuringKeyAcquisitionAllowsAnotherRefresh()
        {
            // 1. Block key acquisition until its caller cancels.
            using StorageResponses storage = new();
            MigrationSasManager manager = storage.CreateManager();
            TaskCompletionSource<bool> started = new(TaskCreationOptions.RunContinuationsAsynchronously);
            storage.BeforeKey = async token => { started.SetResult(true); await Task.Delay(Timeout.Infinite, token); };
            using CancellationTokenSource cancellation = new();
            Task pending = manager.RefreshAsync(cancellation.Token);
            await started.Task;
            cancellation.Cancel();
            await AssertCanceledAsync(pending);
            Assert.AreEqual(0, storage.GateWrites);

            // 2. Cancellation releases the refresh lock.
            await manager.RefreshAsync(default);
            Assert.AreEqual(storage.ServerTime.AddSeconds(15), storage.Expiry);
        }

        [TestMethod]
        [Timeout(10000)]
        public async Task RefreshLoop_CanStopAndRestartAndStopsWhenMigrationEnds()
        {
            // 1. Repeated starts share one loop, which can be stopped and restarted.
            using StorageResponses storage = new();
            MigrationSasManager manager = storage.CreateManager();
            await manager.RefreshAsync(default);
            Task first = manager.StartRefreshLoop();
            try
            {
                Assert.AreSame(first, manager.StartRefreshLoop());
                await manager.StopRefreshing();
                Task second = manager.StartRefreshLoop();
                Assert.AreNotSame(first, second);
                await manager.StopRefreshing();

                // 2. The running loop notices drain and ends without another start.
                await storage.EndAsync();
                await manager.StartRefreshLoop();
                Assert.IsTrue(manager.IsMigrationEnding);
                Assert.AreEqual(1, storage.EndingCalls);
                Assert.IsTrue(manager.StartRefreshLoop().IsCompleted);
            }
            finally
            {
                await manager.StopRefreshing();
            }
        }

        [DataTestMethod]
        [DataRow('q', false)]
        [DataRow('q', true)]
        [DataRow('t', false)]
        [DataRow('t', true)]
        [DataRow('b', false)]
        [DataRow('b', true)]
        public async Task Requests_AuthenticationRetryUsesTheRefreshedSas(char service, bool synchronous)
        {
            // 1. Expire the SAS after the SDK has signed the first request.
            using StorageResponses storage = new();
            MigrationSasManager manager = storage.CreateManager();
            await manager.RefreshAsync(default);
            DateTimeOffset expiry = storage.Expiry;
            storage.WorkloadFailures = 1;
            storage.BeforeWorkloadFailure = () =>
            {
                storage.ServerTime = expiry.AddSeconds(1);
                return Task.CompletedTask;
            };

            // 2. Retry the same body with the new SAS and no identity token.
            await storage.SendWorkloadAsync(service, manager, synchronous);
            Assert.AreEqual(2, storage.Workload.Count);
            Dictionary<string, string> first = Query(storage.Workload[0].Query);
            Dictionary<string, string> retry = Query(storage.Workload[1].Query);
            Assert.AreEqual(expiry, DateTimeOffset.Parse(first["se"], CultureInfo.InvariantCulture));
            Assert.AreEqual(storage.Expiry, DateTimeOffset.Parse(retry["se"], CultureInfo.InvariantCulture));
            Assert.IsTrue(storage.Expiry > expiry);
            Assert.AreNotEqual(first["sig"], retry["sig"]);
            Assert.AreEqual(storage.WorkloadBodies[0], storage.WorkloadBodies[1]);
            Assert.AreEqual("30", retry["timeout"]);
            Assert.AreEqual(3, storage.KeyRequests);
            if (service != 'b')
            {
                Assert.IsTrue(storage.WorkloadVersions.All(version => version == TableUserDelegationKey.ServiceVersion));
            }
        }

        [DataTestMethod]
        [DataRow(false, false)]
        [DataRow(false, true)]
        [DataRow(true, false)]
        [DataRow(true, true)]
        public async Task Requests_AuthenticationRetryStopsAfterOneRetryOrDrain(bool synchronous, bool ending)
        {
            // 1. Reject both attempts, or close the gate after the first rejection.
            using StorageResponses storage = new();
            MigrationSasManager manager = storage.CreateManager();
            await manager.RefreshAsync(default);
            storage.WorkloadFailures = 2;
            if (ending)
            {
                storage.BeforeWorkloadFailure = storage.EndAsync;
            }

            // 2. Drain prevents another send; a second rejection reaches the caller.
            if (ending)
            {
                await Assert.ThrowsExceptionAsync<OrchestrationServiceUnavailableException>(
                    () => storage.SendWorkloadAsync('q', manager, synchronous));
            }
            else
            {
                RequestFailedException error = await Assert.ThrowsExceptionAsync<RequestFailedException>(
                    () => storage.SendWorkloadAsync('q', manager, synchronous));
                Assert.AreEqual("AuthenticationFailed", error.ErrorCode);
            }
            Assert.AreEqual(ending ? 1 : 2, storage.Workload.Count);
        }

        [DataTestMethod]
        [DataRow(403, "AuthenticationFailed", true)]
        [DataRow(403, "AuthorizationPermissionMismatch", false)]
        [DataRow(403, null, false)]
        [DataRow(401, "AuthenticationFailed", false)]
        [DataRow(503, "ServerBusy", false)]
        public async Task Requests_OnlyAuthenticationFailedResponsesRefresh(int status, string? code, bool retry)
        {
            // 1. Return the chosen error without expiring the current SAS.
            using StorageResponses storage = new();
            MigrationSasManager manager = storage.CreateManager();
            await manager.RefreshAsync(default);
            int reads = storage.GateReads;
            storage.WorkloadFailures = 1;
            storage.WorkloadFailureStatus = (HttpStatusCode)status;
            storage.WorkloadFailureCode = code;

            // 2. Only the authentication error refreshes and retries the request.
            if (retry)
            {
                await storage.SendWorkloadAsync('q', manager, synchronous: false);
            }
            else
            {
                await Assert.ThrowsExceptionAsync<RequestFailedException>(
                    () => storage.SendWorkloadAsync('q', manager, synchronous: false));
            }
            Assert.AreEqual(retry ? 2 : 1, storage.Workload.Count);
            Assert.AreEqual(reads + (retry ? 1 : 0), storage.GateReads);
        }

        [DataTestMethod]
        [DataRow("", "?timeout=30")]
        [DataRow("?comp=list&sig=a%2Bb%3D", "?comp=list&sig=a%2Bb%3D&timeout=30")]
        [DataRow("?comp=list&timeout=30&sig=a%2Bb%3D", "?comp=list&timeout=30&sig=a%2Bb%3D")]
        [DataRow("?comp=list&timeout=60&sig=a%2Bb%3D", "?comp=list&sig=a%2Bb%3D&timeout=30")]
        [DataRow("?timeout=30&comp=list&TIMEOUT=60&sig=a%2Bb%3D", "?comp=list&sig=a%2Bb%3D&timeout=30")]
        [DataRow("?timeout=30&comp=list&timeout=30", "?comp=list&timeout=30")]
        [DataRow("?TIMEOUT=30&comp=list", "?comp=list&timeout=30")]
        public async Task Requests_TimeoutPreservesOtherParametersAndAvoidsRewritingCorrectValues(
            string query,
            string expectedQuery)
        {
            // 1. Prepare a request with the supplied timeout and other query parameters.
            using StorageResponses storage = new();
            MigrationSasManager manager = storage.CreateManager();
            await manager.RefreshAsync(default);
            using HttpMessage message = new(storage.CreateRequest(), new ResponseClassifier());
            message.Request.Uri.Reset(new Uri("https://account.queue.core.windows.net/workload" + query));
            MigrationRequestPolicy policy = new(manager, useDelegationVersion: true);

            // 2. Keep a correct timeout in place, or replace it without changing the other parameters.
            policy.OnSendingRequest(message);
            Assert.AreEqual(expectedQuery, message.Request.Uri.ToUri().Query);
            Assert.IsTrue(message.Request.Headers.TryGetValue("x-ms-version", out string? version));
            Assert.AreEqual(TableUserDelegationKey.ServiceVersion, version);

            // 3. A retry keeps the same query and still sets the required service version.
            message.Request.Headers.SetValue("x-ms-version", "old-version");
            policy.OnSendingRequest(message);
            Assert.AreEqual(expectedQuery, message.Request.Uri.ToUri().Query);
            Assert.IsTrue(message.Request.Headers.TryGetValue("x-ms-version", out version));
            Assert.AreEqual(TableUserDelegationKey.ServiceVersion, version);
        }

        [DataTestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task Requests_SdkRetryKeepsOneTimeoutAndRechecksDrain(bool ending)
        {
            // 1. Let the SDK retry a transient Storage failure.
            using StorageResponses storage = new();
            MigrationSasManager manager = storage.CreateManager();
            await manager.RefreshAsync(default);
            storage.WorkloadRetries = 1;
            storage.WorkloadFailures = 1;
            storage.WorkloadFailureStatus = HttpStatusCode.ServiceUnavailable;
            storage.WorkloadFailureCode = "ServerBusy";
            if (ending)
            {
                storage.BeforeWorkloadFailure = async () =>
                {
                    await storage.EndAsync();
                    await manager.RefreshAsync(default);
                };
            }

            // 2. Each retry checks access and keeps a single timeout.
            if (ending)
            {
                await Assert.ThrowsExceptionAsync<OrchestrationServiceUnavailableException>(
                    () => storage.SendWorkloadAsync('q', manager, synchronous: false));
            }
            else
            {
                await storage.SendWorkloadAsync('q', manager, synchronous: false);
            }
            Assert.AreEqual(ending ? 1 : 2, storage.Workload.Count);
            foreach (Uri uri in storage.Workload)
            {
                Assert.AreEqual("30", Query(uri.Query)["timeout"]);
            }
        }

        [DataTestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task Requests_CancellationPreventsAuthenticationRetry(bool synchronous)
        {
            // 1. Cancel the caller after Storage rejects the first request.
            using StorageResponses storage = new();
            MigrationSasManager manager = storage.CreateManager();
            await manager.RefreshAsync(default);
            using CancellationTokenSource cancellation = new();
            storage.WorkloadFailures = 1;
            storage.BeforeWorkloadFailure = () =>
            {
                cancellation.Cancel();
                return Task.CompletedTask;
            };

            // 2. Renewal observes cancellation before another request is sent.
            await AssertCanceledAsync(storage.SendWorkloadAsync('q', manager, synchronous, cancellation.Token));
            Assert.AreEqual(1, storage.Workload.Count);
        }

        [DataTestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task StorageClients_CachedWrappersRenewAndStopAfterDrain(bool sharedKey)
        {
            using StorageResponses storage = new(sharedKey);
            MigratingAzureStorageClient client = storage.CreateMigratingClient();
            Func<Task>[] writes = CachedWrites(client);
            int ending = 0;
            client.MigrationEnding += () => ending++;
            try
            {
                // 1. The first data request initializes migration without service startup.
                foreach (Func<Task> write in writes)
                {
                    await write();
                }
                await client.StopMigrationTokenRefreshAsync();
                DateTimeOffset firstExpiry = storage.Expiry;
                Assert.AreEqual(sharedKey ? 0 : 3, storage.KeyRequests);
                Assert.IsTrue(storage.Workload.All(uri => DateTimeOffset.Parse(Query(uri.Query)["se"]) == firstExpiry));

                // 2. The same wrappers use renewed credentials without fetching more keys.
                storage.ServerTime = firstExpiry.AddSeconds(1);
                await client.InitializeMigrationAsync(refresh: true);
                await client.StopMigrationTokenRefreshAsync();
                storage.Workload.Clear();
                foreach (Func<Task> write in writes)
                {
                    await write();
                }
                Assert.AreEqual(sharedKey ? 0 : 3, storage.KeyRequests);
                Assert.IsTrue(storage.Expiry > firstExpiry);
                Assert.IsTrue(storage.Workload.All(uri => DateTimeOffset.Parse(Query(uri.Query)["se"]) == storage.Expiry));

                // 3. Cached wrappers stop before sending after the client observes migration ending.
                await storage.EndAsync();
                await client.InitializeMigrationAsync(refresh: true);
                int sent = storage.Workload.Count;
                foreach (Func<Task> write in writes)
                {
                    await Assert.ThrowsExceptionAsync<OrchestrationServiceUnavailableException>(write);
                }
                Assert.AreEqual(sent, storage.Workload.Count);
                Assert.IsTrue(client.IsMigrationEnding);
                Assert.AreEqual(1, ending);
            }
            finally
            {
                await client.StopMigrationTokenRefreshAsync();
            }
        }

        [DataTestMethod]
        [DataRow(false)]
        [DataRow(true)]
        [Timeout(15000)]
        public async Task StorageClients_StopWaitsForDrainCallback(bool refreshAfter403)
        {
            // 1. Pause the drain callback.
            using StorageResponses storage = new(sharedKey: true);
            MigratingAzureStorageClient client = storage.CreateMigratingClient();
            TaskCompletionSource<bool> entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            using ManualResetEventSlim release = new();
            client.MigrationEnding += () =>
            {
                entered.SetResult(true);
                release.Wait();
            };

            await client.InitializeMigrationAsync();
            Task request = Task.CompletedTask;
            try
            {
                // 2. Let either a failed request or the renewal loop discover drain.
                if (refreshAfter403)
                {
                    await client.StopMigrationTokenRefreshAsync();
                    storage.WorkloadFailures = 1;
                    storage.BeforeWorkloadFailure = storage.EndAsync;
                    Func<Task> write = CachedWrites(client)[0];
                    request = Task.Run(() => Assert.ThrowsExceptionAsync<OrchestrationServiceUnavailableException>(write));
                }
                else
                {
                    await storage.EndAsync();
                }

                // 3. Shutdown must wait for the callback in both cases.
                await entered.Task;
                Task stopping = client.StopMigrationTokenRefreshAsync();
                Assert.IsFalse(stopping.IsCompleted);
                release.Set();
                await stopping;
            }
            finally
            {
                release.Set();
                await client.StopMigrationTokenRefreshAsync();
                await request;
            }
        }

        [DataTestMethod]
        [DataRow(false, false)]
        [DataRow(true, false)]
        [DataRow(false, true)]
        [DataRow(true, true)]
        [Timeout(15000)]
        public async Task StorageClients_StopWaitsForInitializationOrRestart(bool restart, bool failRefresh)
        {
            using StorageResponses storage = new();
            MigratingAzureStorageClient client = storage.CreateMigratingClient();
            if (restart)
            {
                await client.InitializeMigrationAsync();
                await client.StopMigrationTokenRefreshAsync();
                storage.ServerTime = storage.Expiry.AddSeconds(1);
            }

            // 1. Hold initialization or restart inside a storage read.
            TaskCompletionSource<bool> started = new(TaskCreationOptions.RunContinuationsAsynchronously);
            TaskCompletionSource<bool> release = new(TaskCreationOptions.RunContinuationsAsynchronously);
            storage.AfterRead = async _ =>
            {
                started.SetResult(true);
                await release.Task;
                if (failRefresh)
                {
                    throw new InvalidOperationException("Initialization failed.");
                }
            };
            Task initialization = client.InitializeMigrationAsync(refresh: restart);
            try
            {
                await started.Task;

                // 2. Stop waits even when the renewal loop has not started yet.
                Task stopping = client.StopMigrationTokenRefreshAsync();
                Task repeatedStop = client.StopMigrationTokenRefreshAsync();
                Assert.IsFalse(stopping.IsCompleted);
                Assert.IsFalse(repeatedStop.IsCompleted);
                release.SetResult(true);
                if (failRefresh)
                {
                    await Assert.ThrowsExceptionAsync<InvalidOperationException>(() => initialization);
                }
                else
                {
                    await initialization;
                }
                await Task.WhenAll(stopping, repeatedStop);

                // 3. After stop, a later explicit restart still works.
                int reads = storage.GateReads;
                await client.InitializeMigrationAsync(refresh: true);
                Assert.IsTrue(storage.GateReads > reads);
            }
            finally
            {
                release.TrySetResult(true);
                try
                {
                    await initialization;
                }
                catch (InvalidOperationException) when (failRefresh) { }
                await client.StopMigrationTokenRefreshAsync();
            }
        }

        [DataTestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task StorageClients_OptionsFactoryPreservesPoliciesWithoutSharingMigrationSettings(bool sharedKey)
        {
            // 1. Configure a policy that must run exactly once on each request.
            using StorageResponses storage = new(
                sharedKey: sharedKey,
                retries: 1,
                configureOptions: options => options.AddPolicy(new OptionsHeaderPolicy(), HttpPipelinePosition.PerCall));
            int requests = 0;
            storage.BeforeWorkload = request =>
            {
                Assert.AreEqual("x", request.Headers.GetValues("x-options-policy").Single());
                requests++;
            };
            MigratingAzureStorageClient migrating = storage.CreateMigratingClient();
            try
            {
                // 2. All three SAS clients retain the provider's custom policy.
                foreach (Func<Task> write in CachedWrites(migrating).Take(3))
                {
                    await write();
                }
                Assert.AreEqual(3, requests);
                await migrating.StopMigrationTokenRefreshAsync();
                await storage.EndAsync();
                await migrating.InitializeMigrationAsync(refresh: true);

                // 3. The same provider still creates ordinary clients that retry and ignore the closed gate.
                storage.RequireSasAuthentication = false;
                storage.WorkloadFailures = 1;
                storage.WorkloadFailureStatus = HttpStatusCode.ServiceUnavailable;
                storage.WorkloadFailureCode = "ServerBusy";
                int gateReads = storage.GateReads;
                int keyRequests = storage.KeyRequests;
                storage.FailReads = true;
                storage.FailKeys = true;
                AzureStorageClient ordinary = storage.CreateClient(migrating: false);
                foreach (Func<Task> write in CachedWrites(ordinary).Take(3))
                {
                    await write();
                }
                Assert.AreEqual(7, requests);
                Assert.AreEqual(gateReads, storage.GateReads);
                Assert.AreEqual(keyRequests, storage.KeyRequests);
                Assert.IsTrue(storage.Workload.Skip(3).All(uri => !Query(uri.Query).ContainsKey("timeout")));
                Assert.IsTrue(storage.Workload.Skip(3).All(uri => !Query(uri.Query).ContainsKey("sig")));
            }
            finally
            {
                await migrating.StopMigrationTokenRefreshAsync();
            }
        }

        [DataTestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task StorageClients_BatchDeleteFallbackUsesMigrationAccess(bool ending)
        {
            // 1. Force a batch delete to fall back to individual deletes.
            using StorageResponses storage = new()
            {
                WorkloadFailures = 1,
                WorkloadFailureStatus = HttpStatusCode.NotFound,
                WorkloadFailureCode = "ResourceNotFound",
            };
            MigratingAzureStorageClient client = storage.CreateMigratingClient();
            Table table = client.GetTableReference("Workload");
            TableEntity[] entities =
            {
                new("partition", "first"),
                new("partition", "second"),
            };
            try
            {
                if (ending)
                {
                    storage.BeforeWorkloadFailure = async () =>
                    {
                        await storage.EndAsync();
                        await client.InitializeMigrationAsync(refresh: true);
                    };
                }

                // 2. Fallback deletes use SAS and stop if migration has ended.
                if (ending)
                {
                    await Assert.ThrowsExceptionAsync<OrchestrationServiceUnavailableException>(
                        () => table.DeleteBatchParallelAsync(entities));
                    Assert.AreEqual(1, storage.Workload.Count);
                }
                else
                {
                    TableTransactionResults result = await table.DeleteBatchParallelAsync(entities);
                    Assert.AreEqual(2, result.Responses.Count);
                    Assert.AreEqual(3, storage.Workload.Count);
                }

                Assert.IsTrue(storage.Workload.All(uri => Query(uri.Query).ContainsKey("sig")));
            }
            finally
            {
                await client.StopMigrationTokenRefreshAsync();
            }
        }

        [DataTestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task StorageClients_FailedInitializationCanBeRetried(bool missingGate)
        {
            using StorageResponses storage = new();
            MigratingAzureStorageClient client = storage.CreateMigratingClient();
            JObject gate = storage.Row!;
            storage.Row = missingGate ? null : gate;
            storage.FailKeys = !missingGate;
            try
            {
                // 1. Initialization failure blocks data requests.
                if (missingGate)
                {
                    await Assert.ThrowsExceptionAsync<InvalidOperationException>(() => client.InitializeMigrationAsync());
                }
                else
                {
                    await Assert.ThrowsExceptionAsync<RequestFailedException>(() => client.InitializeMigrationAsync());
                }
                Assert.AreEqual(0, storage.Workload.Count);

                // 2. The same client can retry after the problem is resolved.
                storage.Row = gate;
                storage.FailKeys = false;
                await CachedWrites(client)[0]();
                Assert.AreEqual(1, storage.Workload.Count);
                Assert.IsTrue(Query(storage.Workload[0].Query).ContainsKey("sig"));
            }
            finally
            {
                await client.StopMigrationTokenRefreshAsync();
            }
        }

        [TestMethod]
        public async Task StorageClients_ManagementUsesOriginalCredentialsAndBlocksResourceDeletion()
        {
            using StorageResponses storage = new() { RequireSasAuthentication = false };
            MigratingAzureStorageClient client = storage.CreateMigratingClient();
            Queue queue = client.GetQueueReference("workload");
            Table table = client.GetTableReference("Workload");
            BlobContainer container = client.GetBlobContainerReference("workload");
            Func<Task>[] creates =
            {
                () => queue.CreateIfNotExistsAsync(),
                () => table.CreateIfNotExistsAsync(),
                () => container.CreateIfNotExistsAsync(),
            };
            Func<Task>[] deletes =
            {
                () => queue.DeleteIfExistsAsync(),
                () => table.DeleteAsync(),
                () => table.DeleteIfExistsAsync(),
                () => container.DeleteIfExistsAsync(),
            };
            try
            {
                // 1. Resource creation uses the original credentials.
                foreach (Func<Task> create in creates)
                {
                    await create();
                }
                await client.StopMigrationTokenRefreshAsync();
                Assert.AreEqual(3, storage.Workload.Count);
                Assert.IsTrue(storage.Workload.All(uri => !Query(uri.Query).ContainsKey("sig")));
                Assert.IsTrue(storage.WorkloadAuthorizations.All(value => value is not null));

                // 2. Migration blocks deletion of whole queues, tables, and containers.
                foreach (Func<Task> delete in deletes)
                {
                    await Assert.ThrowsExceptionAsync<OrchestrationServiceUnavailableException>(delete);
                }
                Assert.AreEqual(3, storage.Workload.Count);

                // 3. Management calls also stop after the client observes migration ending.
                await storage.EndAsync();
                await client.InitializeMigrationAsync(refresh: true);
                foreach (Func<Task> create in creates)
                {
                    await Assert.ThrowsExceptionAsync<OrchestrationServiceUnavailableException>(create);
                }
                Assert.AreEqual(3, storage.Workload.Count);

                // 4. Sharing the provider does not restrict an ordinary client.
                AzureStorageClient ordinary = storage.CreateClient(migrating: false);
                await ordinary.GetQueueReference("workload").AddMessageAsync("payload", null);
                Assert.AreEqual(typeof(AzureStorageClient), ordinary.GetType());
                Assert.IsFalse(Query(storage.Workload.Last().Query).ContainsKey("timeout"));
                Assert.IsNotNull(storage.WorkloadAuthorizations.Last());
            }
            finally
            {
                await client.StopMigrationTokenRefreshAsync();
            }
        }

        [DataTestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task StorageClients_GenericRetriesChangeOnlyDuringMigration(bool migrating)
        {
            using StorageResponses storage = new(retries: 1) { RequireSasAuthentication = migrating };
            AzureStorageClient client = storage.CreateClient(migrating);
            storage.WorkloadFailures = 1;
            storage.WorkloadFailureStatus = HttpStatusCode.ServiceUnavailable;
            storage.WorkloadFailureCode = "ServerBusy";
            try
            {
                // 1. Send the same transient failure through each client's SDK pipeline.
                Func<Task> write = CachedWrites(client)[0];
                if (migrating)
                {
                    await Assert.ThrowsExceptionAsync<DurableTaskStorageException>(write);
                }
                else
                {
                    await write();
                }

                // 2. Only migration disables generic retries and adds the server timeout.
                Assert.AreEqual(migrating ? 1 : 2, storage.Workload.Count);
                foreach (Uri uri in storage.Workload)
                {
                    Assert.AreEqual(migrating, Query(uri.Query).ContainsKey("timeout"));
                    Assert.AreEqual(migrating, Query(uri.Query).ContainsKey("sig"));
                }
            }
            finally
            {
                if (client is MigratingAzureStorageClient migratingClient)
                {
                    await migratingClient.StopMigrationTokenRefreshAsync();
                }
            }
        }

        [DataTestMethod]
        [DataRow(0)]
        [DataRow(1)]
        [DataRow(2)]
        public async Task StorageClients_AuthenticationRetryUsesRenewedCredentials(int service)
        {
            using StorageResponses storage = new();
            MigratingAzureStorageClient client = storage.CreateMigratingClient();
            try
            {
                // 1. Expire the SAS after the wrapper sends its first request.
                await client.InitializeMigrationAsync();
                await client.StopMigrationTokenRefreshAsync();
                DateTimeOffset expiry = storage.Expiry;
                storage.WorkloadFailures = 1;
                storage.BeforeWorkloadFailure = () =>
                {
                    storage.ServerTime = expiry.AddSeconds(1);
                    return Task.CompletedTask;
                };

                // 2. Retry once with a new signature and the same body.
                await CachedWrites(client)[service]();
                Assert.AreEqual(2, storage.Workload.Count);
                Assert.AreNotEqual(Query(storage.Workload[0].Query)["sig"], Query(storage.Workload[1].Query)["sig"]);
                Assert.AreEqual(storage.WorkloadBodies[0], storage.WorkloadBodies[1]);
                Assert.AreEqual("30", Query(storage.Workload[1].Query)["timeout"]);
            }
            finally
            {
                await client.StopMigrationTokenRefreshAsync();
            }
        }

        [DataTestMethod]
        [DataRow("queue", false)]
        [DataRow("queue", true)]
        [DataRow("table", false)]
        [DataRow("blob", false)]
        [DataRow("management", false)]
        [Timeout(10000)]
        public async Task StorageClients_CanceledInitializationCanBeRetried(
            string operation,
            bool blockKeys)
        {
            // 1. Hold the first operation in a gate or key read.
            using StorageResponses storage = new();
            MigratingAzureStorageClient client = storage.CreateMigratingClient();
            TaskCompletionSource<bool> started = new(TaskCreationOptions.RunContinuationsAsynchronously);
            async Task block(CancellationToken token)
            {
                started.SetResult(true);
                await Task.Delay(Timeout.Infinite, token);
            }
            if (blockKeys)
            {
                storage.BeforeKey = block;
            }
            else
            {
                storage.AfterRead = block;
            }

            using CancellationTokenSource cancellation = new();
            Task pending = RunAsync(cancellation.Token);
            try
            {
                await started.Task;

                // 2. Cancellation stops initialization before any workload request is sent.
                cancellation.Cancel();
                await AssertCanceledAsync(pending);
                Assert.AreEqual(0, storage.Workload.Count);
                Assert.AreEqual(0, storage.GateWrites);

                // 3. Another operation can initialize; later calls reuse that result.
                await CachedWrites(client)[0]();
                int reads = storage.GateReads;
                int keys = storage.KeyRequests;
                await CachedWrites(client)[1]();
                Assert.AreEqual(reads, storage.GateReads);
                Assert.AreEqual(keys, storage.KeyRequests);
                Assert.AreEqual(2, storage.Workload.Count);
                Assert.AreEqual(1, storage.GateWrites);
            }
            finally
            {
                cancellation.Cancel();
                await client.StopMigrationTokenRefreshAsync();
            }

            async Task RunAsync(CancellationToken token)
            {
                switch (operation)
                {
                    case "queue":
                        await client.GetQueueReference("workload").GetMessagesAsync(1, TimeSpan.FromSeconds(30), token);
                        break;
                    case "table":
                        await client.GetTableReference("Workload").InsertEntityAsync(new TableEntity("instance", ""), token);
                        break;
                    case "blob":
                        await client.GetBlobReference(new Uri("https://account.blob.core.windows.net/workload/payload"))
                            .UploadTextAsync("payload", cancellationToken: token);
                        break;
                    case "management":
                        await client.GetBlobContainerReference("workload").CreateIfNotExistsAsync(token);
                        break;
                    default:
                        Assert.Fail("Unknown operation.");
                        break;
                }
            }
        }

        [DataTestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task StorageClients_PagingAndResourceChecksUseOriginalCredentials(bool sharedKey)
        {
            // 1. Make migration initialization fail if any read attempts it.
            using StorageResponses storage = new(sharedKey: sharedKey)
            {
                FailReads = true,
                FailKeys = true,
                RequireSasAuthentication = false,
            };
            MigratingAzureStorageClient client = storage.CreateMigratingClient();
            try
            {
                // 2. Paging and table/container existence checks still work.
                TableQueryResults<TableEntity> rows = await client.GetTableReference("Workload")
                    .ExecuteQueryAsync<TableEntity>().GetResultsAsync();
                Assert.AreEqual(0, rows.Entities.Count);
                await using (IAsyncEnumerator<Blob> blobs = client.GetBlobContainerReference("workload")
                    .ListBlobsAsync().GetAsyncEnumerator())
                {
                    Assert.IsFalse(await blobs.MoveNextAsync());
                }

                Assert.IsFalse(await client.GetTableReference("Workload").ExistsAsync());
                Assert.IsFalse(await client.GetBlobContainerReference("workload").ExistsAsync());

                // 3. These reads do not need the migration gate or keys.
                Assert.AreEqual(4, storage.Workload.Count);
                Assert.AreEqual(0, storage.GateReads);
                Assert.AreEqual(0, storage.GateWrites);
                Assert.AreEqual(0, storage.KeyRequests);
                foreach (Uri request in storage.Workload)
                {
                    Assert.IsFalse(Query(request.Query).ContainsKey("sig"));
                }
                foreach (string? authorization in storage.WorkloadAuthorizations)
                {
                    Assert.IsNotNull(authorization);
                }
            }
            finally
            {
                await client.StopMigrationTokenRefreshAsync();
            }
        }

        [DataTestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task StorageClients_BlobAndQueueExistenceUseMigrationCredentials(bool sharedKey)
        {
            using StorageResponses storage = new(sharedKey);
            MigratingAzureStorageClient client = storage.CreateMigratingClient();
            Queue queue = client.GetQueueReference("workload");
            Blob blob = client.GetBlobContainerReference("workload").GetBlobReference("payload");
            Func<Task<bool>>[] checks =
            {
                () => queue.ExistsAsync(),
                () => blob.ExistsAsync(),
            };
            try
            {
                // 1. Existence checks initialize migration and use its SAS.
                foreach (Func<Task<bool>> check in checks)
                {
                    Assert.IsFalse(await check());
                }
                await client.StopMigrationTokenRefreshAsync();
                Assert.AreEqual(2, storage.Workload.Count);
                Assert.AreEqual(sharedKey ? 0 : 3, storage.KeyRequests);
                foreach (Uri request in storage.Workload)
                {
                    Assert.IsTrue(Query(request.Query).ContainsKey("sig"));
                    Assert.AreEqual("30", Query(request.Query)["timeout"]);
                }

                // 2. The same wrappers stop sending when migration ends.
                await storage.EndAsync();
                await client.InitializeMigrationAsync(refresh: true);
                foreach (Func<Task<bool>> check in checks)
                {
                    await Assert.ThrowsExceptionAsync<OrchestrationServiceUnavailableException>(() => check());
                }
                Assert.AreEqual(2, storage.Workload.Count);
            }
            finally
            {
                await client.StopMigrationTokenRefreshAsync();
            }
        }

        [TestMethod]
        [Timeout(10000)]
        public async Task StorageClients_CanceledWaiterDoesNotCancelInitialization()
        {
            // 1. Hold the first caller in initialization.
            using StorageResponses storage = new();
            MigratingAzureStorageClient client = storage.CreateMigratingClient();
            TaskCompletionSource<bool> started = new(TaskCreationOptions.RunContinuationsAsynchronously);
            TaskCompletionSource<bool> release = new(TaskCreationOptions.RunContinuationsAsynchronously);
            storage.AfterRead = async _ => { started.SetResult(true); await release.Task; };
            Task first = client.EnsureAccessAsync(default);
            await started.Task;
            try
            {
                // 2. Cancel one waiter while another still waits for the same initialization.
                using CancellationTokenSource cancellation = new();
                Task canceled = client.EnsureAccessAsync(cancellation.Token);
                Task waiting = client.EnsureAccessAsync(default);
                cancellation.Cancel();
                await AssertCanceledAsync(canceled);
                Assert.IsFalse(first.IsCompleted);
                Assert.IsFalse(waiting.IsCompleted);
                Assert.AreEqual(1, storage.GateReads);

                // 3. The remaining callers finish after just one initialization.
                release.SetResult(true);
                await Task.WhenAll(first, waiting);
                // Key acquisition rereads the gate before granting access.
                Assert.AreEqual(2, storage.GateReads);
                Assert.AreEqual(1, storage.GateWrites);
                Assert.AreEqual(3, storage.KeyRequests);
            }
            finally
            {
                release.TrySetResult(true);
                await first;
                await client.StopMigrationTokenRefreshAsync();
            }
        }

        static Func<Task>[] CachedWrites(AzureStorageClient client)
        {
            Queue queue = client.GetQueueReference("workload");
            Table table = client.GetTableReference("Workload");
            Blob blob = client.GetBlobContainerReference("workload").GetBlobReference("payload");
            Blob uriBlob = client.GetBlobReference(new Uri("https://account.blob.core.windows.net/workload/uri-payload"));
            return new Func<Task>[]
            {
                () => queue.AddMessageAsync("payload", null),
                () => table.InsertEntityAsync(new TableEntity("instance", string.Empty)),
                () => blob.UploadTextAsync("payload"),
                () => uriBlob.UploadTextAsync("payload"),
            };
        }

        static async Task AssertCanceledAsync(Task task)
        {
            try
            {
                await task;
                Assert.Fail("The caller should observe cancellation.");
            }
            catch (OperationCanceledException) { }
        }

        static Dictionary<string, string> Query(string signature) => signature.TrimStart('?').Split('&')
            .Where(part => part.Length > 0)
            .Select(part => part.Split(new[] { '=' }, 2))
            .ToDictionary(parts => parts[0], parts => Uri.UnescapeDataString(parts[1]));

        sealed class OptionsHeaderPolicy : HttpPipelineSynchronousPolicy
        {
            public override void OnSendingRequest(HttpMessage message)
            {
                message.Request.Headers.TryGetValue("x-options-policy", out string? value);
                message.Request.Headers.SetValue("x-options-policy", value + "x");
            }
        }

        // Real SDK clients use this local handler; no requests reach Azure.
        sealed class StorageResponses : HttpPipelineTransport, IDisposable
        {
            readonly StorageAccountClientProvider provider;
            readonly int managementRetries;
            readonly Action<ClientOptions>? configureOptions;
            int revision;

            public StorageResponses(
                bool sharedKey = false,
                int retries = 0,
                Func<BlobClientOptions>? blobOptionsFactory = null,
                Action<ClientOptions>? configureOptions = null)
            {
                this.managementRetries = retries;
                this.configureOptions = configureOptions;
                TestCredential credential = new TestCredential();
                string connection = "DefaultEndpointsProtocol=https;AccountName=account;AccountKey=" + Convert.ToBase64String(new byte[32]) + ";EndpointSuffix=core.windows.net";
                this.provider = sharedKey
                    ? new StorageAccountClientProvider(
                        StorageServiceClientProvider.ForBlobWithOptionsFactory(connection, () => this.Options(blobOptionsFactory?.Invoke() ?? new BlobClientOptions())),
                        StorageServiceClientProvider.ForQueueWithOptionsFactory(connection, () => this.Options(new QueueClientOptions())),
                        StorageServiceClientProvider.ForTableWithOptionsFactory(connection, () => this.Options(new TableClientOptions())))
                    : new StorageAccountClientProvider(
                        StorageServiceClientProvider.ForBlobWithOptionsFactory("account", credential, () => this.Options(blobOptionsFactory?.Invoke() ?? new BlobClientOptions())),
                        StorageServiceClientProvider.ForQueueWithOptionsFactory("account", credential, () => this.Options(new QueueClientOptions())),
                        StorageServiceClientProvider.ForTableWithOptionsFactory("account", credential, () => this.Options(new TableClientOptions())));
                this.Control = new AzureStorageMigration(this.provider.Table.CreateClient(this.provider.Table.CreateOptions()), "TestHub");
                this.Row = new JObject
                {
                    ["PartitionKey"] = string.Empty,
                    ["RowKey"] = this.MigrationId.ToString("D"),
                    ["MigrationId@odata.type"] = "Edm.Guid",
                    ["MigrationId"] = this.MigrationId,
                    ["IsDraining"] = false,
                    ["AccessExpiresAt@odata.type"] = "Edm.DateTime",
                    ["AccessExpiresAt"] = DateTimeOffset.FromUnixTimeSeconds(0),
                    ["odata.etag"] = "v0",
                };
            }

            public Guid MigrationId { get; } = Guid.NewGuid();
            public DateTimeOffset ServerTime { get; set; } = new DateTimeOffset(2030, 1, 1, 0, 0, 0, TimeSpan.Zero);
            public JObject? Row { get; set; }
            public DateTimeOffset Expiry => this.Row!["AccessExpiresAt"]!.ToObject<DateTimeOffset>();
            public int GateReads { get; private set; }
            public int GateWrites { get; private set; }
            public int WorkloadFailures { get; set; }
            public int WorkloadRetries { get; set; }
            public HttpStatusCode WorkloadFailureStatus { get; set; } = HttpStatusCode.Forbidden;
            public string? WorkloadFailureCode { get; set; } = "AuthenticationFailed";
            public Func<Task>? BeforeWorkloadFailure { get; set; }
            public Action<HttpRequestMessage>? BeforeWorkload { get; set; }
            public bool RequireSasAuthentication { get; set; } = true;
            public List<string?> WorkloadAuthorizations { get; } = new();
            public List<Uri> Workload { get; } = new();
            public List<string> WorkloadBodies { get; } = new();
            public List<string> WorkloadVersions { get; } = new();
            public int KeyRequests { get; private set; }
            public int Conflicts { get; private set; }
            public int EndingCalls { get; private set; }
            public bool FailReads { get; set; }
            public bool FailKeys { get; set; }
            public Func<CancellationToken, Task>? AfterRead { get; set; }
            public Func<Task>? BeforeWrite { get; set; }
            public Func<CancellationToken, Task>? BeforeKey { get; set; }
            public AzureStorageMigration Control { get; }

            public MigratingAzureStorageClient CreateMigratingClient() => (MigratingAzureStorageClient)this.CreateClient(migrating: true);

            public AzureStorageClient CreateClient(bool migrating = false) => AzureStorageClient.Create(
                new AzureStorageOrchestrationServiceSettings { TaskHubName = "TestHub", StorageAccountClientProvider = this.provider },
                migrating ? this.MigrationId : null);

            public MigrationSasManager CreateManager() => new MigrationSasManager(
                new AzureStorageOrchestrationServiceSettings { TaskHubName = "TestHub", StorageAccountClientProvider = this.provider },
                this.MigrationId,
                this.provider.Blob.CreateClient(this.provider.Blob.CreateOptions()),
                this.provider.Queue.CreateClient(this.provider.Queue.CreateOptions()),
                this.provider.Table.CreateClient(this.provider.Table.CreateOptions()),
                this.provider.Table,
                () => this.EndingCalls++);

            public async Task EndAsync()
            {
                AzureStorageMigration.Gate gate = (await this.Control.ReadAsync(default, this.MigrationId))!;
                gate.IsMigrationEnding = true;
                Assert.IsTrue(await this.Control.TryUpdateAsync(gate, default));
            }

            public async Task SendWorkloadAsync(char service, MigrationSasManager manager, bool synchronous, CancellationToken cancellationToken = default)
            {
                switch (service)
                {
                    case 'q':
                        QueueClient queue = new(new Uri("https://account.queue.core.windows.net/workload"),
                            manager.GetCredential('q', "workload"), this.WorkloadOptions(new QueueClientOptions(), manager, true));
                        if (synchronous) queue.SendMessage("payload", cancellationToken);
                        else await queue.SendMessageAsync("payload", cancellationToken);
                        break;
                    case 't':
                        TableClient table = new(new Uri("https://account.table.core.windows.net/Workload"),
                            manager.GetCredential('t', "Workload"), this.WorkloadOptions(new TableClientOptions(), manager, true));
                        if (synchronous) table.AddEntity(new TableEntity("instance", string.Empty), cancellationToken);
                        else await table.AddEntityAsync(new TableEntity("instance", string.Empty), cancellationToken);
                        break;
                    case 'b':
                        BlobClient blob = new(new Uri("https://account.blob.core.windows.net/workload/payload"),
                            manager.GetCredential('b', "workload"), this.WorkloadOptions(new BlobClientOptions(), manager, false));
                        if (synchronous) blob.Upload(BinaryData.FromString("payload"), overwrite: true, cancellationToken);
                        else await blob.UploadAsync(BinaryData.FromString("payload"), overwrite: true, cancellationToken);
                        break;
                    default:
                        throw new ArgumentOutOfRangeException(nameof(service));
                }
            }

            T WorkloadOptions<T>(T options, MigrationSasManager manager, bool delegationVersion) where T : ClientOptions
            {
                options.Transport = this;
                options.Retry.MaxRetries = this.WorkloadRetries;
                options.Retry.Delay = TimeSpan.Zero;
                options.AddPolicy(new MigrationSasRetryPolicy(manager), HttpPipelinePosition.PerCall);
                options.AddPolicy(new MigrationRequestPolicy(manager, delegationVersion), HttpPipelinePosition.PerRetry);
                return options;
            }

            T Options<T>(T options) where T : ClientOptions
            {
                options.Transport = this;
                options.Retry.Delay = TimeSpan.Zero;
                options.Retry.MaxRetries = this.managementRetries;
                this.configureOptions?.Invoke(options);
                return options;
            }

            async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
            {
                Uri uri = request.RequestUri!;
                if (uri.Query.Contains("comp=userdelegationkey"))
                {
                    this.KeyRequests++;
                    Func<CancellationToken, Task>? hook = this.BeforeKey;
                    this.BeforeKey = null;
                    if (hook is not null) await hook(cancellationToken);
                    if (this.FailKeys) return this.Error(HttpStatusCode.ServiceUnavailable, "ServerBusy");
                    string service = uri.Host.Contains(".table.") ? "t" : uri.Host.Contains(".queue.") ? "q" : "b";
                    XElement body = new XElement("UserDelegationKey",
                        new XElement("SignedOid", "11111111-1111-1111-1111-111111111111"),
                        new XElement("SignedTid", "22222222-2222-2222-2222-222222222222"),
                        new XElement("SignedStart", this.ServerTime.AddMinutes(-15).ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture)),
                        new XElement("SignedExpiry", this.ServerTime.AddHours(24).ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture)),
                        new XElement("SignedService", service),
                        new XElement("SignedVersion", "2025-07-05"),
                        new XElement("Value", Convert.ToBase64String(new byte[32])));
                    return this.Response(HttpStatusCode.OK, body.ToString(), "application/xml");
                }

                if (!uri.AbsolutePath.StartsWith("/TestHubMigrationCtrl", StringComparison.Ordinal))
                {
                    this.BeforeWorkload?.Invoke(request);
                    this.Workload.Add(uri);
                    this.WorkloadBodies.Add(request.Content is null ? string.Empty : await request.Content.ReadAsStringAsync());
                    this.WorkloadVersions.Add(request.Headers.GetValues("x-ms-version").Single());
                    this.WorkloadAuthorizations.Add(request.Headers.Authorization?.ToString());
                    if (this.RequireSasAuthentication)
                    {
                        Assert.IsNull(request.Headers.Authorization, "SAS requests must not use identity authentication.");
                    }
                    if (this.WorkloadFailures > 0)
                    {
                        this.WorkloadFailures--;
                        Func<Task>? hook = this.BeforeWorkloadFailure;
                        this.BeforeWorkloadFailure = null;
                        if (hook is not null) await hook();
                        XElement error = new("Error", new XElement("Code", this.WorkloadFailureCode ?? "Unknown"),
                            new XElement("Message", "The request failed."));
                        HttpResponseMessage failure = this.Response(this.WorkloadFailureStatus, error.ToString(), "application/xml");
                        if (this.WorkloadFailureCode is not null) failure.Headers.Add("x-ms-error-code", this.WorkloadFailureCode);
                        return failure;
                    }
                    if (request.Method == HttpMethod.Head
                        || (request.Method == HttpMethod.Get && uri.Host.Contains(".queue.") && !uri.AbsolutePath.EndsWith("/messages"))
                        || (request.Method == HttpMethod.Get && uri.Host.Contains(".blob.") && uri.Query.Contains("restype=container") && !uri.Query.Contains("comp=")))
                    {
                        string code = uri.Host.Contains(".queue.") ? "QueueNotFound"
                            : uri.Query.Contains("restype=container") ? "ContainerNotFound" : "BlobNotFound";
                        HttpResponseMessage missing = this.Response(
                            HttpStatusCode.NotFound,
                            $"<Error><Code>{code}</Code><Message>The resource does not exist.</Message></Error>",
                            "application/xml");
                        missing.Headers.Add("x-ms-error-code", code);
                        return missing;
                    }
                    if (request.Method == HttpMethod.Get && uri.AbsolutePath == "/Tables")
                    {
                        return this.Response(HttpStatusCode.OK, "{\"value\":[]}");
                    }
                    if (request.Method == HttpMethod.Get && uri.Host.Contains(".table.") && uri.AbsolutePath != "/Tables")
                    {
                        return this.Response(HttpStatusCode.OK, "{\"value\":[]}");
                    }
                    if (request.Method == HttpMethod.Get && uri.Host.Contains(".blob.") && uri.Query.Contains("comp=list"))
                    {
                        return this.Response(
                            HttpStatusCode.OK,
                            "<EnumerationResults><Blobs /><NextMarker /></EnumerationResults>",
                            "application/xml");
                    }
                    if (uri.AbsolutePath == "/Tables")
                    {
                        return this.Response(HttpStatusCode.Created, "{\"TableName\":\"Workload\"}");
                    }
                    if (uri.Host.Contains(".queue."))
                    {
                        return this.Response(HttpStatusCode.Created,
                            $"<QueueMessagesList><QueueMessage><MessageId>id</MessageId><InsertionTime>{this.ServerTime:R}</InsertionTime><ExpirationTime>{this.ServerTime.AddDays(7):R}</ExpirationTime><PopReceipt>receipt</PopReceipt><TimeNextVisible>{this.ServerTime:R}</TimeNextVisible></QueueMessage></QueueMessagesList>",
                            "application/xml");
                    }
                    return this.Response(uri.Host.Contains(".blob.") ? HttpStatusCode.Created : HttpStatusCode.NoContent);
                }

                Assert.AreEqual($"/TestHubMigrationCtrl(PartitionKey='',RowKey='{this.MigrationId:D}')", Uri.UnescapeDataString(uri.AbsolutePath));
                if (request.Method == HttpMethod.Get)
                {
                    this.GateReads++;
                    if (this.FailReads) return this.Error(HttpStatusCode.ServiceUnavailable, "ServerBusy");
                    HttpResponseMessage response = this.Row is null ? this.Error(HttpStatusCode.NotFound, "ResourceNotFound")
                        : this.Response(HttpStatusCode.OK, this.Row.ToString());
                    Func<CancellationToken, Task>? afterRead = this.AfterRead;
                    this.AfterRead = null;
                    if (afterRead is not null) await afterRead(cancellationToken);
                    return response;
                }

                Assert.AreEqual(HttpMethod.Put, request.Method, "The manager must not create the control row.");
                Func<Task>? beforeWrite = this.BeforeWrite;
                this.BeforeWrite = null;
                if (beforeWrite is not null) await beforeWrite();
                if (this.Row is null) return this.Error(HttpStatusCode.NotFound, "ResourceNotFound");
                if (request.Headers.GetValues("If-Match").Single() != this.Row.Value<string>("odata.etag"))
                {
                    this.Conflicts++;
                    return this.Error(HttpStatusCode.PreconditionFailed, "UpdateConditionNotSatisfied");
                }
                this.Row = JObject.Parse(await request.Content!.ReadAsStringAsync());
                Assert.AreEqual(this.MigrationId, this.Row["MigrationId"]!.ToObject<Guid>());
                this.Row["odata.etag"] = "v" + (++this.revision).ToString(CultureInfo.InvariantCulture);
                this.GateWrites++;
                return this.Response(HttpStatusCode.NoContent);
            }

            HttpResponseMessage Response(HttpStatusCode status, string body = "", string type = "application/json")
            {
                HttpResponseMessage response = new HttpResponseMessage(status)
                {
                    Content = new StreamContent(new ResponseStream(Encoding.UTF8.GetBytes(body))),
                };
                response.Content.Headers.ContentType = new System.Net.Http.Headers.MediaTypeHeaderValue(type);
                response.Headers.Date = this.ServerTime;
                response.Headers.TryAddWithoutValidation("ETag", this.Row?.Value<string>("odata.etag") ?? "v0");
                return response;
            }

            HttpResponseMessage Error(HttpStatusCode status, string code)
            {
                HttpResponseMessage response = this.Response(status, new JObject
                {
                    ["odata.error"] = new JObject { ["code"] = code, ["message"] = new JObject { ["lang"] = "en-US", ["value"] = code } },
                }.ToString());
                response.Headers.Add("x-ms-error-code", code);
                return response;
            }

            public override Request CreateRequest() => HttpClientTransport.Shared.CreateRequest();

            public override void Process(HttpMessage message) => this.ProcessAsync(message).AsTask().GetAwaiter().GetResult();

            public override async ValueTask ProcessAsync(HttpMessage message)
            {
                message.CancellationToken.ThrowIfCancellationRequested();
                using HttpRequestMessage request = new HttpRequestMessage(new HttpMethod(message.Request.Method.Method), message.Request.Uri.ToUri());
                if (message.Request.Content is not null)
                {
                    using MemoryStream body = new MemoryStream();
                    await message.Request.Content.WriteToAsync(body, message.CancellationToken);
                    request.Content = new ByteArrayContent(body.ToArray());
                }
                foreach (HttpHeader header in message.Request.Headers)
                {
                    if (!request.Headers.TryAddWithoutValidation(header.Name, header.Value))
                    {
                        request.Content?.Headers.TryAddWithoutValidation(header.Name, header.Value);
                    }
                }
                using HttpResponseMessage response = await this.SendAsync(request, message.CancellationToken);
                message.Response = new StorageResponse(response, await response.Content.ReadAsByteArrayAsync());
                if (request.Method == HttpMethod.Head)
                {
                    // HEAD responses have no body.
                    message.Response.ContentStream = null;
                }
            }

            public void Dispose() { }
        }

        sealed class StorageResponse : Response
        {
            readonly Dictionary<string, string> headers;

            public StorageResponse(HttpResponseMessage response, byte[] body)
            {
                this.Status = (int)response.StatusCode;
                this.ReasonPhrase = response.ReasonPhrase ?? string.Empty;
                this.ContentStream = new ResponseStream(body);
                this.headers = response.Headers.Concat(response.Content.Headers)
                    .ToDictionary(header => header.Key, header => string.Join(",", header.Value), StringComparer.OrdinalIgnoreCase);
            }

            public override int Status { get; }
            public override string ReasonPhrase { get; }
            public override Stream? ContentStream { get; set; }
            public override string ClientRequestId { get; set; } = string.Empty;
            public override void Dispose() { }
            protected override bool ContainsHeader(string name) => this.headers.ContainsKey(name);
            protected override bool TryGetHeader(string name, out string value) => this.headers.TryGetValue(name, out value!);
            protected override bool TryGetHeaderValues(string name, out IEnumerable<string> values)
            {
                bool found = this.headers.TryGetValue(name, out string? value);
                values = found ? new[] { value! } : Array.Empty<string>();
                return found;
            }
            protected override IEnumerable<HttpHeader> EnumerateHeaders() => this.headers.Select(pair => new HttpHeader(pair.Key, pair.Value));
        }

        // Keep the response body available until the SDK has finished reading it.
        sealed class ResponseStream : MemoryStream
        {
            public ResponseStream(byte[] bytes) : base(bytes) { }
            protected override void Dispose(bool disposing) { }
        }

        sealed class TestCredential : TokenCredential
        {
            public override AccessToken GetToken(TokenRequestContext requestContext, CancellationToken cancellationToken)
            {
                cancellationToken.ThrowIfCancellationRequested();
                return new AccessToken("test-token", DateTimeOffset.UtcNow.AddHours(1));
            }

            public override ValueTask<AccessToken> GetTokenAsync(TokenRequestContext requestContext, CancellationToken cancellationToken) =>
                new ValueTask<AccessToken>(this.GetToken(requestContext, cancellationToken));
        }
    }
}
