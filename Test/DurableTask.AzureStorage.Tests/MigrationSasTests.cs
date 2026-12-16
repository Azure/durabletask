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
    using System.Reflection;
    using System.Threading;
    using System.Threading.Tasks;
    using Azure;
    using Azure.Core;
    using Azure.Core.Pipeline;
    using Azure.Data.Tables;
    using Azure.Storage.Blobs;
    using Azure.Storage.Queues;
    using DurableTask.AzureStorage.Storage;
    using DurableTask.Core.Entities;
    using Microsoft.VisualStudio.TestTools.UnitTesting;
    using Newtonsoft.Json.Linq;

    [TestClass]
    public class MigrationSasTests
    {
        [TestMethod]
        public async Task ControlOwner_RoundTripsThroughCreationRenewalAndDrain()
        {
            using var storage = new StorageResponses();
            await TestHelpers.CreateMigrationControlAsync(storage.Settings, storage.MigrationId);
            using var service = new AzureStorageOrchestrationService(storage.Settings, storage.MigrationId);
            var client = GetPrivateField<MigratingAzureStorageClient>(service, "azureStorageClient");
            try
            {
                await client.InitializeMigrationAsync();
                await client.StopMigrationTokenRefreshAsync();

                DateTimeOffset firstExpiry = storage.Expiry;
                int writes = storage.GateWrites;
                await TestHelpers.CreateMigrationControlAsync(storage.Settings, storage.MigrationId);
                Assert.AreEqual(writes, storage.GateWrites, "A duplicate creation must not reset an existing gate.");
                Assert.AreEqual(firstExpiry, storage.Expiry);

                storage.ServerTime = storage.ServerTime.AddSeconds(5);
                await client.InitializeMigrationAsync(refresh: true);
                await client.StopMigrationTokenRefreshAsync();
                Assert.AreEqual(storage.ServerTime.AddSeconds(15), storage.Expiry);
                DateTimeOffset finalExpiry = storage.Expiry;
                await storage.EndMigrationAsync();

                AzureStorageMigration.Gate gate = (await storage.Control.ReadAsync(default, storage.MigrationId))!;
                Assert.AreEqual(storage.MigrationId, gate.MigrationId);
                Assert.IsTrue(gate.IsMigrationEnding);
                Assert.AreEqual(finalExpiry, gate.AccessExpiresAt, "Drain must preserve the published deadline.");
                foreach (JObject body in storage.GateWriteBodies)
                {
                    Assert.AreEqual("Edm.Guid", body.Value<string>("MigrationId@odata.type"));
                    Assert.AreEqual(storage.MigrationId, body["MigrationId"]!.ToObject<Guid>());
                    Assert.AreEqual(storage.MigrationId.ToString("D"), body.Value<string>("RowKey"));
                }
            }
            finally
            {
                await client.StopMigrationTokenRefreshAsync();
            }
        }

        [TestMethod]
        public async Task ControlRows_NewAttemptDoesNotReopenRetainedAttempt()
        {
            using var storage = new StorageResponses();
            await TestHelpers.CreateMigrationControlAsync(storage.Settings, storage.MigrationId);
            var oldClient = new MigratingAzureStorageClient(storage.Settings, storage.MigrationId);
            Guid newMigrationId = Guid.NewGuid();
            var newClient = new MigratingAzureStorageClient(storage.Settings, newMigrationId);
            try
            {
                await storage.EndMigrationAsync();
                AzureStorageMigration.Gate oldGate = (await storage.Control.ReadAsync(default, storage.MigrationId))!;
                int writes = storage.GateWrites;

                // A delayed old host must observe its retained drain flag instead of recreating an active gate.
                await oldClient.InitializeMigrationAsync();
                Assert.IsTrue(oldClient.IsMigrationEnding);
                await Assert.ThrowsExceptionAsync<OrchestrationServiceUnavailableException>(() => oldClient.EnsureAccessAsync(default));
                Assert.AreEqual(writes, storage.GateWrites);

                await TestHelpers.CreateMigrationControlAsync(storage.Settings, newMigrationId);
                await newClient.InitializeMigrationAsync();
                await newClient.StopMigrationTokenRefreshAsync();
                Assert.IsFalse(newClient.IsMigrationEnding);
                Assert.AreEqual(2, storage.Gates.Count);
                AzureStorageMigration.Gate newGate = (await storage.Control.ReadAsync(default, newMigrationId))!;
                Assert.AreEqual(newMigrationId, newGate.MigrationId);
                Assert.IsFalse(newGate.IsMigrationEnding);
                Assert.AreEqual(storage.ServerTime.AddSeconds(15), newGate.AccessExpiresAt);

                storage.ServerTime = storage.ServerTime.AddSeconds(5);
                await newClient.InitializeMigrationAsync(refresh: true);
                await newClient.StopMigrationTokenRefreshAsync();
                newGate = (await storage.Control.ReadAsync(default, newMigrationId))!;
                Assert.AreEqual(storage.ServerTime.AddSeconds(15), newGate.AccessExpiresAt);
                AzureStorageMigration.Gate retained = (await storage.Control.ReadAsync(default, storage.MigrationId))!;
                Assert.AreEqual(oldGate.ETag, retained.ETag, "Renewing a new attempt must not write an old attempt's row.");
                Assert.AreEqual(oldGate.AccessExpiresAt, retained.AccessExpiresAt);
                Assert.IsTrue(retained.IsMigrationEnding);
            }
            finally
            {
                await oldClient.StopMigrationTokenRefreshAsync();
                await newClient.StopMigrationTokenRefreshAsync();
            }
        }

        [DataTestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task Ending_RejectsEntityAndHubApisWithoutSendingRequests(bool warmClients)
        {
            using var storage = new StorageResponses();
            await TestHelpers.CreateMigrationControlAsync(storage.Settings, storage.MigrationId);
            var service = new AzureStorageOrchestrationService(storage.Settings, storage.MigrationId);
            var client = (MigratingAzureStorageClient)typeof(AzureStorageOrchestrationService)
                .GetField("azureStorageClient", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(service)!;
            // Capture the entity API before drain so reuse also exercises the guard.
            EntityBackendQueries entities = ((IEntityOrchestrationService)service).EntityBackendQueries!;
            try
            {
                // Cover both cached clients and a host that has not initialized migration.
                if (warmClients)
                {
                    await client.InitializeMigrationAsync();
                    await client.StopMigrationTokenRefreshAsync();
                    foreach (Func<Task> write in CachedWrites(client)) await write();
                    await service.CreateIfNotExistsAsync();
                }
                // Close the gate and make the service observe the transition.
                await storage.EndMigrationAsync();
                await client.InitializeMigrationAsync(refresh: true);
                Assert.IsTrue(service.IsMigrationEnding);
                int sentBefore = storage.Workload.Count;
                // Every hub and entity API must reject access after observing drain.
                Func<Task>[] calls =
                {
                    () => service.CreateAsync(),
                    () => service.CreateAsync(false),
                    () => service.CreateAsync(true),
                    () => service.CreateIfNotExistsAsync(),
                    () => service.DeleteAsync(false),
                    () => service.DeleteAsync(true),
                    () => entities.GetEntityAsync(new EntityId("test", "key")),
                    () => entities.QueryEntitiesAsync(new EntityBackendQueries.EntityQuery(), default),
                    () => entities.CleanEntityStorageAsync(default, default),
                };
                foreach (Func<Task> call in calls)
                {
                    await Assert.ThrowsExceptionAsync<OrchestrationServiceUnavailableException>(call);
                }
                // Rejection must happen before any business request reaches Storage.
                Assert.AreEqual(sentBefore, storage.Workload.Count);
            }
            finally
            {
                await client.StopMigrationTokenRefreshAsync();
            }
        }

        [TestMethod]
        public async Task CachedClients_UseRenewedCredentialsAndRejectRequestsAfterDrain()
        {
            using var storage = new StorageResponses();
            await TestHelpers.CreateMigrationControlAsync(storage.Settings, storage.MigrationId);
            var client = new MigratingAzureStorageClient(storage.Settings, storage.MigrationId);
            Func<Task>[] writes = CachedWrites(client);
            try
            {
                // A client-only host must initialize without AzureStorageOrchestrationService.StartAsync.
                await writes[0]();
                await client.StopMigrationTokenRefreshAsync();
                await writes[1]();
                await writes[2]();
                DateTimeOffset firstExpiry = storage.Expiry;
                Assert.AreEqual(storage.ServerTime.AddSeconds(15), firstExpiry);
                Assert.AreEqual(3, storage.DelegationRequests);
                AssertRequestsUseExpiry(storage.Workload, firstExpiry);

                // Move past the first expiry and renew SAS tokens using the same delegation keys.
                storage.ServerTime = storage.ServerTime.AddSeconds(20);
                await client.InitializeMigrationAsync(refresh: true);
                await client.StopMigrationTokenRefreshAsync();
                Assert.IsTrue(storage.Expiry > firstExpiry);
                Assert.AreEqual(3, storage.DelegationRequests, "Renewing SAS should reuse the delegation keys.");

                // The same cached clients must now send the new expiry on every request.
                storage.Workload.Clear();
                foreach (Func<Task> write in writes)
                {
                    await write();
                }
                AssertRequestsUseExpiry(storage.Workload, storage.Expiry);

                // After the client sees drain, cached clients must reject writes before sending them.
                await storage.EndMigrationAsync();
                await client.InitializeMigrationAsync(refresh: true);
                int sentBefore = storage.Workload.Count;
                foreach (Func<Task> write in writes)
                {
                    await Assert.ThrowsExceptionAsync<OrchestrationServiceUnavailableException>(write);
                }
                Assert.AreEqual(sentBefore, storage.Workload.Count, "Even previously cached clients must stop before sending a request.");
            }
            finally
            {
                await client.StopMigrationTokenRefreshAsync();
            }
        }

        [DataTestMethod]
        [DataRow(3, false)]
        [DataRow(4, true)]
        [DataRow(9, true)]
        public async Task Renewal_PreservesFourSecondCadenceWithElevenSecondMargin(int elapsedSeconds, bool shouldRenew)
        {
            using var storage = new StorageResponses();
            await TestHelpers.CreateMigrationControlAsync(storage.Settings, storage.MigrationId);
            var client = new MigratingAzureStorageClient(storage.Settings, storage.MigrationId);
            try
            {
                await client.InitializeMigrationAsync();
                await client.StopMigrationTokenRefreshAsync();
                Func<Task>[] writes = CachedWrites(client);
                foreach (Func<Task> write in writes)
                {
                    await write();
                }
                DateTimeOffset firstExpiry = storage.Expiry;
                Assert.AreEqual(storage.ServerTime.AddSeconds(15), firstExpiry);
                int writesBefore = storage.GateWrites;
                storage.ServerTime = storage.ServerTime.AddSeconds(elapsedSeconds);

                await client.InitializeMigrationAsync(refresh: true);
                await client.StopMigrationTokenRefreshAsync();

                Assert.AreEqual(writesBefore + (shouldRenew ? 1 : 0), storage.GateWrites);
                Assert.AreEqual(shouldRenew ? storage.ServerTime.AddSeconds(15) : firstExpiry, storage.Expiry);
                Assert.AreEqual(3, storage.DelegationRequests, "Renewal must reuse the cached delegation keys.");
                storage.Workload.Clear();
                // The same cached clients must now send the new expiry on every request.
                foreach (Func<Task> write in writes)
                {
                    await write();
                }
                AssertRequestsUseExpiry(storage.Workload, storage.Expiry);
            }
            finally
            {
                await client.StopMigrationTokenRefreshAsync();
            }
        }

        [TestMethod]
        public async Task Renewal_LosingEtagRaceToDrainDoesNotExtendAccess()
        {
            using var storage = new StorageResponses();
            await TestHelpers.CreateMigrationControlAsync(storage.Settings, storage.MigrationId);
            var client = new MigratingAzureStorageClient(storage.Settings, storage.MigrationId);
            try
            {
                await client.InitializeMigrationAsync();
                await client.StopMigrationTokenRefreshAsync();
                // Save the last published deadline so we can check that drain does not extend it.
                DateTimeOffset finalExpiry = storage.Expiry;
                int writesBeforeDrain = storage.GateWrites;
                // Start drain after renewal reads the gate but before it writes the new expiry.
                // Setting the ServerTime to 5 seconds past will indicate that it is approaching the expiry
                // and should renew
                storage.ServerTime = storage.ServerTime.AddSeconds(5);
                storage.BeforeUpdate = storage.EndMigrationAsync;

                await client.InitializeMigrationAsync(refresh: true);

                // The stale renewal must lose its ETag check and leave the drain deadline unchanged.
                Assert.IsTrue(client.IsMigrationEnding);
                Assert.AreEqual(finalExpiry, storage.Expiry, "A stalled renewal must not extend the drain deadline.");
                Assert.AreEqual(writesBeforeDrain + 1, storage.GateWrites, "Only the drain update should commit.");
                Assert.AreEqual(1, storage.EtagConflicts);
            }
            finally
            {
                await client.StopMigrationTokenRefreshAsync();
            }
        }

        [DataTestMethod]
        [DataRow(true)]
        [DataRow(false)]
        public async Task Initialization_ObservesDrainBeforeStartupOrDuringKeyAcquisition(bool beforeStartup)
        {
            using var storage = new StorageResponses();
            await TestHelpers.CreateMigrationControlAsync(storage.Settings, storage.MigrationId);
            var client = new MigratingAzureStorageClient(storage.Settings, storage.MigrationId);

            // Drain can start before this host starts or while it fetches a key.
            if (beforeStartup)
            {
                await storage.EndMigrationAsync();
            }
            else
            {
                storage.BeforeKeyResponse = storage.EndMigrationAsync;
            }

            try
            {
                await client.InitializeMigrationAsync();

                // Startup must notice drain without publishing a SAS deadline or allowing access.
                Assert.IsTrue(client.IsMigrationEnding);
                Assert.AreEqual(DateTimeOffset.FromUnixTimeSeconds(0), storage.Expiry, "No SAS deadline may be published after drain wins.");
                Assert.AreEqual(2, storage.GateWrites, "Only initial creation and drain should commit.");
                await Assert.ThrowsExceptionAsync<OrchestrationServiceUnavailableException>(() => client.EnsureAccessAsync(default));
                if (beforeStartup)
                {
                    Assert.AreEqual(0, storage.DelegationRequests);
                }
            }
            finally
            {
                await client.StopMigrationTokenRefreshAsync();
            }
        }

        [DataTestMethod]
        [DataRow(true)]
        [DataRow(false)]
        public async Task Initialization_CanRetryFailureButRenewalCannotRecreateMissingGate(bool initialFailure)
        {
            using var storage = new StorageResponses();
            await TestHelpers.CreateMigrationControlAsync(storage.Settings, storage.MigrationId);
            var client = new MigratingAzureStorageClient(storage.Settings, storage.MigrationId);
            try
            {
                if (initialFailure)
                {
                    // Fail the first startup attempt while it reads the gate.
                    storage.FailGateReads = true;
                    await Assert.ThrowsExceptionAsync<RequestFailedException>(() => client.InitializeMigrationAsync());
                    // Once reads work again, startup may retry using the prepared row.
                    storage.FailGateReads = false;
                    await client.InitializeMigrationAsync();
                    Assert.IsTrue(storage.GateExists);
                    Assert.IsFalse(client.IsMigrationEnding);
                    Assert.AreEqual(storage.ServerTime.AddSeconds(15), storage.Expiry);
                }
                else
                {
                    await client.InitializeMigrationAsync();
                    await client.StopMigrationTokenRefreshAsync();
                    // Remove a gate that the client has already used successfully.
                    int writes = storage.GateWrites;
                    storage.Gates.Remove(storage.MigrationId.ToString("D"));

                    // Renewal must fail instead of recreating the gate and allowing access again.
                    await Assert.ThrowsExceptionAsync<InvalidOperationException>(() => client.InitializeMigrationAsync(refresh: true));

                    Assert.IsFalse(storage.GateExists);
                    Assert.AreEqual(writes, storage.GateWrites, "A missing gate during renewal must not restore access.");
                }
            }
            finally
            {
                await client.StopMigrationTokenRefreshAsync();
            }
        }

        [TestMethod]
        public async Task Initialization_MissingControlRowFailsWithoutGrantingAccess()
        {
            using StorageResponses storage = new();
            MigratingAzureStorageClient client = new(storage.Settings, storage.MigrationId);
            try
            {
                // 1. A new host cannot create the row or issue credentials.
                await Assert.ThrowsExceptionAsync<InvalidOperationException>(() => client.InitializeMigrationAsync());
                Assert.IsFalse(storage.GateExists);
                Assert.AreEqual(0, storage.GateWrites);
                Assert.AreEqual(0, storage.DelegationRequests);
                Assert.AreEqual(0, storage.Workload.Count);

                // 2. Startup can retry after preparation creates the row.
                await TestHelpers.CreateMigrationControlAsync(storage.Settings, storage.MigrationId);
                await client.InitializeMigrationAsync();
                await client.StopMigrationTokenRefreshAsync();
                Assert.AreEqual(storage.ServerTime.AddSeconds(15), storage.Expiry);

                // 3. After rollback deletes the row, a restarted host cannot recreate it.
                storage.Gates.Remove(storage.MigrationId.ToString("D"));
                int writes = storage.GateWrites;
                int keys = storage.DelegationRequests;
                MigratingAzureStorageClient restarted = new(storage.Settings, storage.MigrationId);
                await Assert.ThrowsExceptionAsync<InvalidOperationException>(() => restarted.InitializeMigrationAsync());
                Assert.IsFalse(storage.GateExists);
                Assert.AreEqual(writes, storage.GateWrites);
                Assert.AreEqual(keys, storage.DelegationRequests);
            }
            finally
            {
                await client.StopMigrationTokenRefreshAsync();
            }
        }

        [DataTestMethod]
        [DataRow(true)]
        [DataRow(false)]
        public async Task Requests_DisableSdkRetriesAndBoundServerTimeoutOnlyDuringMigration(bool migrating)
        {
            using var storage = new StorageResponses();
            if (migrating)
            {
                await TestHelpers.CreateMigrationControlAsync(storage.Settings, storage.MigrationId);
            }
            AzureStorageClient client = AzureStorageClient.Create(storage.Settings, migrating ? storage.MigrationId : (Guid?)null);
            try
            {
                if (client is MigratingAzureStorageClient migrationClient)
                {
                    await migrationClient.InitializeMigrationAsync();
                    await migrationClient.StopMigrationTokenRefreshAsync();
                }
                // Fail one request for each service to check whether its SDK retries the write.
                foreach (Func<Task> write in CachedWrites(client))
                {
                    storage.Workload.Clear();
                    storage.FailNextWorkload = true;
                    if (migrating)
                    {
                        await Assert.ThrowsExceptionAsync<DurableTaskStorageException>(write);
                    }
                    else
                    {
                        await write();
                    }

                    // Migration writes make one attempt; normal writes retry and succeed.
                    Assert.AreEqual(migrating ? 1 : 2, storage.Workload.Count);
                    // Only migration requests should carry a SAS token and the 30-second server timeout.
                    foreach (Uri request in storage.Workload)
                    {
                        Dictionary<string, string> query = Query(request);
                        Assert.AreEqual(migrating, query.ContainsKey("sig"));
                        Assert.AreEqual(migrating, query.ContainsKey("timeout"));
                        if (migrating)
                        {
                            Assert.AreEqual("30", query["timeout"]);
                        }
                    }
                }
                // Normal clients should not create a migration gate or request delegation keys.
                if (!migrating)
                {
                    Assert.IsFalse(storage.GateExists);
                    Assert.AreEqual(0, storage.DelegationRequests);
                }
            }
            finally
            {
                if (client is MigratingAzureStorageClient migrationClient)
                {
                    await migrationClient.StopMigrationTokenRefreshAsync();
                }
            }
        }

        [DataTestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task WorkerStop_KeepsClientCredentialsRenewingUntilGateCloses(bool forced)
        {
            using var storage = new StorageResponses();
            await TestHelpers.CreateMigrationControlAsync(storage.Settings, storage.MigrationId);
            using var service = new AzureStorageOrchestrationService(storage.Settings, storage.MigrationId);
            var client = GetPrivateField<MigratingAzureStorageClient>(service, "azureStorageClient");
            try
            {
                Func<Task>[] writes = CachedWrites(client);
                foreach (Func<Task> write in writes) await write();
                DateTimeOffset firstExpiry = storage.Expiry;
                var manager = GetPrivateField<MigrationSasManager>(client, "migration");
                Task renewal = GetPrivateField<Task>(manager, "renewalTask");

                // Exercise the real worker stop without starting unrelated queue listeners or leases.
                using var shutdown = new CancellationTokenSource();
                typeof(AzureStorageOrchestrationService).GetField("shutdownSource", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(service, shutdown);
                typeof(AzureStorageOrchestrationService).GetField("statsLoop", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(service, Task.CompletedTask);
                await service.StopAsync(forced);
                Assert.IsTrue(shutdown.IsCancellationRequested, "Worker shutdown must still be signaled.");
                Assert.IsFalse(renewal.IsCompleted, "Worker stop must not stop credentials needed by clients.");

                // Confirm that the renewl loop is still running by manually "expiring" the SAS renewl deadline
                storage.ServerTime = firstExpiry.AddSeconds(10);
                using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
                while (storage.Expiry <= firstExpiry) await Task.Delay(20, deadline.Token);
                var refreshLock = GetPrivateField<SemaphoreSlim>(manager, "refreshLock");
                await refreshLock.WaitAsync(deadline.Token);
                refreshLock.Release(); // The renewal has finished updating the cached credentials.

                // Confirm that the renewed SAS credentials are actually used on subsequent requests
                storage.Workload.Clear();
                foreach (Func<Task> write in writes) await write();
                AssertRequestsUseExpiry(storage.Workload, storage.Expiry);
                Assert.IsTrue(storage.Expiry > storage.ServerTime);

                // Concurrent worker/client initialization must reuse the surviving loop.
                await Task.WhenAll(Enumerable.Range(0, 8).Select(_ => client.InitializeMigrationAsync(refresh: true)));
                Assert.AreSame(renewal, GetPrivateField<Task>(manager, "renewalTask"));

                // Now end migration and confirm that the renewal loop stops and the gate is closed
                DateTimeOffset finalExpiry = storage.Expiry;
                await storage.EndMigrationAsync();
                Assert.AreSame(renewal, await Task.WhenAny(renewal, Task.Delay(TimeSpan.FromSeconds(10))));
                await renewal;
                Assert.IsTrue(service.IsMigrationEnding);
                Assert.AreEqual(finalExpiry, storage.Expiry, "Gate closure must prevent further expiry extension.");
                int sentBefore = storage.Workload.Count;
                foreach (Func<Task> write in writes)
                    await Assert.ThrowsExceptionAsync<OrchestrationServiceUnavailableException>(write);
                Assert.AreEqual(sentBefore, storage.Workload.Count);
            }
            finally
            {
                await client.StopMigrationTokenRefreshAsync();
            }
        }

        [TestMethod]
        public async Task ServiceDispose_StopsClientOnlyRenewal()
        {
            using var storage = new StorageResponses();
            await TestHelpers.CreateMigrationControlAsync(storage.Settings, storage.MigrationId);
            using var service = new AzureStorageOrchestrationService(storage.Settings, storage.MigrationId);
            var client = GetPrivateField<MigratingAzureStorageClient>(service, "azureStorageClient");
            try
            {
                // A client-only service may renew without ever starting a worker.
                await CachedWrites(client)[0]();
                var manager = GetPrivateField<MigrationSasManager>(client, "migration");
                Task renewal = GetPrivateField<Task>(manager, "renewalTask");
                Assert.IsFalse(renewal.IsCompleted);

                service.Dispose();

                Assert.AreSame(renewal, await Task.WhenAny(renewal, Task.Delay(TimeSpan.FromSeconds(10))));
                await renewal;
                Assert.IsTrue(GetPrivateField<CancellationTokenSource>(manager, "renewalSource").IsCancellationRequested);
            }
            finally
            {
                await client.StopMigrationTokenRefreshAsync();
            }
        }

        [DataTestMethod]
        [DataRow(false)]
        [DataRow(true)]
        [Timeout(10000)]
        public async Task Requests_ExpiredSasRetriesWithNewCredential(bool synchronous)
        {
            using var storage = new StorageResponses();
            await TestHelpers.CreateMigrationControlAsync(storage.Settings, storage.MigrationId);
            storage.Settings.MaxStorageOperationConcurrency = 1;
            var client = new MigratingAzureStorageClient(storage.Settings, storage.MigrationId);
            try
            {
                // 1. Cache the clients and stop background renewal.
                await client.InitializeMigrationAsync();
                await client.StopMigrationTokenRefreshAsync();
                Func<Task>[] writes = CachedWrites(client);
                if (synchronous)
                {
                    QueueClient queue = client.GetQueueClient(new QueueClient(new Uri("https://account.queue.core.windows.net/testhub-control-00")));
                    TableClient table = client.GetTableClient(new TableClient(new Uri("https://account.table.core.windows.net/TestHubInstances")));
                    BlobContainerClient blobs = client.GetBlobContainerClient(new BlobContainerClient(new Uri("https://account.blob.core.windows.net/testhub-largemessages")));
                    writes = new Func<Task>[]
                    {
                        () => { queue.SendMessage("message"); return Task.CompletedTask; },
                        () => { table.AddEntity(new TableEntity("instance", string.Empty)); return Task.CompletedTask; },
                        () => { blobs.GetBlobClient("payload").Upload(BinaryData.FromString("payload"), overwrite: true); return Task.CompletedTask; },
                    };
                }
                foreach (Func<Task> write in writes)
                {
                    // 2. Expire the first request after it was signed.
                    storage.Workload.Clear();
                    storage.WorkloadBodies.Clear();
                    DateTimeOffset oldExpiry = storage.Expiry;
                    storage.AuthenticationFailures = 1;
                    await write();

                    // 3. Retry the same body once with only the new SAS.
                    Assert.AreEqual(2, storage.Workload.Count);
                    Assert.AreEqual(oldExpiry, DateTimeOffset.Parse(Query(storage.Workload[0])["se"], CultureInfo.InvariantCulture));
                    Assert.AreEqual(storage.Expiry, DateTimeOffset.Parse(Query(storage.Workload[1])["se"], CultureInfo.InvariantCulture));
                    Assert.IsTrue(storage.Expiry > oldExpiry);
                    Assert.AreEqual(storage.WorkloadBodies[0], storage.WorkloadBodies[1]);
                    Assert.AreEqual("30", Query(storage.Workload[1])["timeout"]);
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
        public async Task Requests_AuthenticationFailureStopsAfterOneRetryOrDrain(bool ending)
        {
            using var storage = new StorageResponses();
            await TestHelpers.CreateMigrationControlAsync(storage.Settings, storage.MigrationId);
            var client = new MigratingAzureStorageClient(storage.Settings, storage.MigrationId);
            try
            {
                // 1. Reject the request, either twice or after closing the gate.
                await client.InitializeMigrationAsync();
                await client.StopMigrationTokenRefreshAsync();
                DateTimeOffset oldExpiry = storage.Expiry;
                storage.AuthenticationFailures = 2;
                if (ending)
                {
                    storage.BeforeAuthenticationFailure = storage.EndMigrationAsync;
                }
                Func<Task> write = CachedWrites(client)[0];

                // 2. A second rejection escapes. Drain prevents the second attempt entirely.
                if (ending)
                {
                    await Assert.ThrowsExceptionAsync<OrchestrationServiceUnavailableException>(write);
                    Assert.AreEqual(oldExpiry, storage.Expiry);
                }
                else
                {
                    await Assert.ThrowsExceptionAsync<DurableTaskStorageException>(write);
                }
                Assert.AreEqual(ending ? 1 : 2, storage.Workload.Count);
            }
            finally
            {
                await client.StopMigrationTokenRefreshAsync();
            }
        }

        [DataTestMethod]
        [DataRow("AuthorizationPermissionMismatch", "Signature not valid in the specified time frame", true, false)]
        [DataRow("AuthenticationFailed", "Signature did not match", true, true)]
        [DataRow("AuthenticationFailed", "Signature not valid in the specified time frame", false, true)]
        [DataRow("AuthenticationFailed", "", true, true)]
        public async Task Requests_OnlyAuthenticationFailedResponsesRetry(string code, string detail, bool expired, bool shouldRetry)
        {
            using var storage = new StorageResponses();
            await TestHelpers.CreateMigrationControlAsync(storage.Settings, storage.MigrationId);
            var client = new MigratingAzureStorageClient(storage.Settings, storage.MigrationId);
            try
            {
                // 1. Return the chosen error code and detail.
                await client.InitializeMigrationAsync();
                await client.StopMigrationTokenRefreshAsync();
                int gateWrites = storage.GateWrites;
                storage.AuthenticationFailures = 1;
                storage.AuthenticationErrorCode = code;
                storage.AuthenticationErrorDetail = detail;
                storage.ExpireBeforeAuthenticationFailure = expired;

                // 2. Retry authentication failures, regardless of the detail or expiry.
                if (shouldRetry)
                {
                    await CachedWrites(client)[0]();
                    Assert.AreEqual(2, storage.Workload.Count);
                }
                else
                {
                    await Assert.ThrowsExceptionAsync<DurableTaskStorageException>(CachedWrites(client)[0]);
                    Assert.AreEqual(1, storage.Workload.Count);
                    Assert.AreEqual(gateWrites, storage.GateWrites);
                }
            }
            finally
            {
                await client.StopMigrationTokenRefreshAsync();
            }
        }

        static T GetPrivateField<T>(object instance, string name) =>
            (T)instance.GetType().GetField(name, BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(instance)!;

        static Func<Task>[] CachedWrites(AzureStorageClient client)
        {
            // Reuse the wrappers: recreating them would hide a stale cached-credential bug.
            Queue queue = client.GetQueueReference("testhub-control-00");
            Table table = client.GetTableReference("TestHubInstances");
            Blob blob = client.GetBlobReference("testhub-largemessages", "payload");
            return new Func<Task>[]
            {
                () => queue.AddMessageAsync("message", null),
                () => table.InsertEntityAsync(new TableEntity("instance", string.Empty)),
                () => blob.UploadTextAsync("payload"),
            };
        }

        static void AssertRequestsUseExpiry(IReadOnlyList<Uri> requests, DateTimeOffset expiry)
        {
            // Check that queue, table, and blob requests all use the expected SAS expiry.
            Assert.AreEqual(3, requests.Count);
            foreach (Uri request in requests)
            {
                Dictionary<string, string> query = Query(request);
                Assert.IsFalse(string.IsNullOrEmpty(query["sig"]));
                Assert.AreEqual(expiry, DateTimeOffset.Parse(query["se"], CultureInfo.InvariantCulture));
            }
        }

        static Dictionary<string, string> Query(Uri uri) => uri.Query.TrimStart('?')
            .Split(new[] { '&' }, StringSplitOptions.RemoveEmptyEntries)
            .Select(part => part.Split(new[] { '=' }, 2))
            .ToDictionary(pair => pair[0], pair => Uri.UnescapeDataString(pair[1]));

        // Each response owns its in-memory body for the duration of the SDK pipeline.
        sealed class ResponseStream : MemoryStream
        {
            public ResponseStream(byte[] content) : base(content) { }
            protected override void Dispose(bool disposing) { }
        }

        // Use a dummy identity token; the fake transport handles every request locally.
        sealed class TestCredential : TokenCredential
        {
            readonly bool assertTableScope;

            public TestCredential(bool assertTableScope = false) => this.assertTableScope = assertTableScope;

            public override AccessToken GetToken(TokenRequestContext context, CancellationToken cancellationToken)
            {
                if (this.assertTableScope)
                {
                    CollectionAssert.AreEqual(new[] { "https://storage.azure.com/.default" }, context.Scopes,
                        "Table gate access and delegation-key acquisition must request the Storage resource scope.");
                }
                return new AccessToken("test-token", DateTimeOffset.UtcNow.AddHours(1));
            }

            public override ValueTask<AccessToken> GetTokenAsync(TokenRequestContext context, CancellationToken cancellationToken) =>
                new ValueTask<AccessToken>(this.GetToken(context, cancellationToken));
        }

        // Keep the actual SDK serialization, signing, authentication policies and retry pipelines.
        // Only Storage responses and its clock are simulated, including conditional gate writes.
        sealed class StorageResponses : HttpPipelineTransport, IDisposable
        {
            // Gate version, increased after each accepted write to produce a new ETag.
            int revision;

            public StorageResponses()
            {
                // Use real SDK clients, but send their requests to this fake Storage service.
                HttpPipelineTransport transport = this;
                var credential = new TestCredential();
                var provider = new StorageAccountClientProvider(
                    StorageServiceClientProvider.ForBlobWithOptionsFactory("account", credential, () => Options(new BlobClientOptions())),
                    StorageServiceClientProvider.ForQueueWithOptionsFactory("account", credential, () => Options(new QueueClientOptions())),
                    StorageServiceClientProvider.ForTableWithOptionsFactory(
                        "account",
                        new TestCredential(assertTableScope: true),
                        () => Options(new TableClientOptions())));
                this.Settings = new AzureStorageOrchestrationServiceSettings { TaskHubName = "TestHub", StorageAccountClientProvider = provider };
                this.Control = new AzureStorageMigration(provider.Table.CreateClient(provider.Table.CreateOptions()), "TestHub");

                T Options<T>(T options) where T : ClientOptions
                {
                    options.Transport = transport;
                    // Allow one retry without waiting, so tests can see whether migration disables it.
                    options.Retry.MaxRetries = 1;
                    options.Retry.Mode = RetryMode.Fixed;
                    options.Retry.Delay = TimeSpan.Zero;
                    return options;
                }
            }

            // Settings that send all SDK requests through this fake Storage service.
            public AzureStorageOrchestrationServiceSettings Settings { get; }

            public Guid MigrationId { get; } = Guid.NewGuid();

            // Real gate helper used by tests to create the gate and start drain.
            public AzureStorageMigration Control { get; }

            // Clock returned in Storage responses; tests advance it to trigger renewal.
            public DateTimeOffset ServerTime { get; set; } = new DateTimeOffset(2030, 1, 1, 0, 0, 0, TimeSpan.Zero);

            // Last SAS access deadline saved in the gate.
            public DateTimeOffset Expiry => this.Gates[this.MigrationId.ToString("D")]["AccessExpiresAt"]!.ToObject<DateTimeOffset>();

            // Whether the gate row exists; tests can clear this to simulate its removal.
            public bool GateExists => this.Gates.ContainsKey(this.MigrationId.ToString("D"));

            public Dictionary<string, JObject> Gates { get; } = new Dictionary<string, JObject>(StringComparer.Ordinal);

            // Number of gate inserts and updates that committed successfully.
            public int GateWrites { get; private set; }

            public List<JObject> GateWriteBodies { get; } = new List<JObject>();

            // Number of gate updates rejected because their ETag was out of date.
            public int EtagConflicts { get; private set; }

            // Number of delegation key requests across blob, queue, and table services.
            public int DelegationRequests { get; private set; }

            // Return a server-busy error for gate reads while this is set.
            public bool FailGateReads { get; set; }

            // Fail the next data request, then clear the flag so a retry can succeed.
            public bool FailNextWorkload { get; set; }

            public int AuthenticationFailures { get; set; }
            public string AuthenticationErrorCode { get; set; } = "AuthenticationFailed";
            public string AuthenticationErrorDetail { get; set; } = "Signature not valid in the specified time frame";
            public bool ExpireBeforeAuthenticationFailure { get; set; } = true;
            public Func<Task>? BeforeAuthenticationFailure { get; set; }
            public List<string> WorkloadBodies { get; } = new List<string>();

            // Run once before checking the ETag on the next gate update.
            public Func<Task>? BeforeUpdate { get; set; }

            // Run once before returning the next delegation key response.
            public Func<Task>? BeforeKeyResponse { get; set; }

            // Data request URLs, including retries; excludes gate and delegation key requests.
            public List<Uri> Workload { get; } = new List<Uri>();

            // Current gate version in the format used by table responses and ETag checks.
            string ETag => $"W/\"{this.revision}\"";

            public async Task EndMigrationAsync()
            {
                // Start drain through the same conditional gate update used by production code.
                AzureStorageMigration.Gate gate = (await this.Control.ReadAsync(default, this.MigrationId))!;
                gate.IsMigrationEnding = true;
                Assert.IsTrue(await this.Control.TryUpdateAsync(gate, default));
            }

            async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
            {
                Uri uri = request.RequestUri!;
                string body = request.Content == null ? string.Empty : await request.Content.ReadAsStringAsync();
                // Return a test delegation key for the requested service, after any injected drain.
                if (uri.Query.Contains("comp=userdelegationkey"))
                {
                    this.DelegationRequests++;
                    if (this.BeforeKeyResponse is Func<Task> hook)
                    {
                        this.BeforeKeyResponse = null;
                        await hook();
                    }
                    string service = uri.Host.Split('.')[1].Substring(0, 1);
                    return Respond(200, $"<UserDelegationKey><SignedOid>11111111-1111-1111-1111-111111111111</SignedOid><SignedTid>22222222-2222-2222-2222-222222222222</SignedTid><SignedStart>{this.ServerTime.AddMinutes(-15):yyyy-MM-ddTHH:mm:ssZ}</SignedStart><SignedExpiry>{this.ServerTime.AddHours(24):yyyy-MM-ddTHH:mm:ssZ}</SignedExpiry><SignedService>{service}</SignedService><SignedVersion>2025-07-05</SignedVersion><Value>{Convert.ToBase64String(new byte[32])}</Value></UserDelegationKey>", "application/xml");
                }
                if (uri.AbsolutePath == "/Tables")
                {
                    return Respond(201, "{\"TableName\":\"TestHubMigrationCtrl\"}");
                }
                if (uri.AbsolutePath.StartsWith("/TestHubMigrationCtrl", StringComparison.Ordinal))
                {
                    bool inserting = request.Method == HttpMethod.Post;
                    string rowKey;
                    if (inserting)
                    {
                        rowKey = JObject.Parse(body).Value<string>("RowKey")!;
                    }
                    else
                    {
                        string path = Uri.UnescapeDataString(uri.AbsolutePath);
                        const string RowKeyPrefix = "RowKey='";
                        int start = path.IndexOf(RowKeyPrefix, StringComparison.Ordinal);
                        Assert.IsTrue(start >= 0, "Control operations must address a single migration row.");
                        start += RowKeyPrefix.Length;
                        rowKey = path.Substring(start, path.IndexOf('\'', start) - start);
                    }
                    Assert.IsTrue(Guid.TryParseExact(rowKey, "D", out _), "The control row key must be the migration GUID.");

                    // Return the saved gate and ETag, or the read failure requested by the test.
                    if (request.Method == HttpMethod.Get)
                    {
                        if (this.FailGateReads)
                        {
                            return Error(503, "ServerBusy");
                        }
                        if (!this.Gates.TryGetValue(rowKey, out JObject? gateRow))
                        {
                            return Error(404, "ResourceNotFound");
                        }
                        return Respond(200, gateRow.ToString());
                    }

                    // Run each race hook once, just before checking whether the write can commit.
                    Func<Task>? hook = inserting ? null : this.BeforeUpdate;
                    if (!inserting) this.BeforeUpdate = null;
                    if (hook != null) await hook();
                    // Reject duplicate inserts and updates that used an old ETag.
                    bool exists = this.Gates.TryGetValue(rowKey, out JObject? existing);
                    if (inserting && exists) return Error(409, "EntityAlreadyExists");
                    if (!inserting && !exists) return Error(404, "ResourceNotFound");
                    if (!inserting && request.Headers.GetValues("If-Match").Single() != existing!.Value<string>("odata.etag"))
                    {
                        this.EtagConflicts++;
                        return Error(412, "UpdateConditionNotSatisfied");
                    }
                    // Save an accepted gate write and give it a new ETag.
                    JObject row = JObject.Parse(body);
                    Assert.AreEqual(string.Empty, row.Value<string>("PartitionKey"));
                    Assert.AreEqual(rowKey, row.Value<string>("RowKey"));
                    Assert.AreEqual(Guid.Parse(rowKey), row["MigrationId"]!.ToObject<Guid>());
                    this.GateWriteBodies.Add((JObject)row.DeepClone());
                    this.revision++;
                    row["odata.etag"] = this.ETag;
                    this.Gates[rowKey] = row;
                    this.GateWrites++;
                    return Respond(204);
                }

                // Record data requests and check that SAS requests do not also send an identity token.
                this.Workload.Add(uri);
                this.WorkloadBodies.Add(body);
                if (Query(uri).ContainsKey("sig"))
                {
                    Assert.IsNull(request.Headers.Authorization, "SAS workload requests must not fall back to the source identity.");
                }
                // Fail only the next data request, so an SDK retry would succeed.
                if (this.FailNextWorkload)
                {
                    this.FailNextWorkload = false;
                    return Error(503, "ServerBusy");
                }
                if (this.AuthenticationFailures > 0)
                {
                    this.AuthenticationFailures--;
                    if (this.ExpireBeforeAuthenticationFailure)
                    {
                        this.ServerTime = DateTimeOffset.Parse(Query(uri)["se"], CultureInfo.InvariantCulture).AddSeconds(1);
                    }
                    if (this.BeforeAuthenticationFailure is Func<Task> hook)
                    {
                        this.BeforeAuthenticationFailure = null;
                        await hook();
                    }
                    return Error(403, this.AuthenticationErrorCode, this.AuthenticationErrorDetail);
                }
                // Return the success response each SDK expects for its write.
                if (uri.Host.Contains(".queue."))
                {
                    return Respond(201, $"<QueueMessagesList><QueueMessage><MessageId>id</MessageId><InsertionTime>{this.ServerTime:R}</InsertionTime><ExpirationTime>{this.ServerTime.AddDays(7):R}</ExpirationTime><PopReceipt>receipt</PopReceipt><TimeNextVisible>{this.ServerTime:R}</TimeNextVisible></QueueMessage></QueueMessagesList>", "application/xml");
                }
                return Respond(uri.Host.Contains(".blob.") ? 201 : 204);

                HttpResponseMessage Respond(int status, string content = "", string type = "application/json")
                {
                    var response = new HttpResponseMessage((HttpStatusCode)status)
                    {
                        RequestMessage = request,
                        Content = new StreamContent(new ResponseStream(System.Text.Encoding.UTF8.GetBytes(content))),
                    };
                    response.Content.Headers.ContentType = new System.Net.Http.Headers.MediaTypeHeaderValue(type);
                    // Use the fake server clock and current gate version in response headers.
                    response.Headers.Date = this.ServerTime;
                    response.Headers.TryAddWithoutValidation("ETag", this.ETag);
                    return response;
                }

                HttpResponseMessage Error(int status, string code, string? detail = null)
                {
                    // Match each service's error format so the SDK handles errors normally.
                    HttpResponseMessage response = uri.Host.Contains(".table.")
                        ? Respond(status, new JObject { ["odata.error"] = new JObject { ["code"] = code, ["message"] = new JObject { ["lang"] = "en-US", ["value"] = detail ?? code } } }.ToString())
                        : Respond(status, $"<Error><Code>{code}</Code><Message>{detail ?? code}</Message></Error>", "application/xml");
                    response.Headers.TryAddWithoutValidation("x-ms-error-code", code);
                    return response;
                }
            }

            public override Request CreateRequest() => HttpClientTransport.Shared.CreateRequest();
            public override void Process(HttpMessage message) => this.ProcessAsync(message).AsTask().GetAwaiter().GetResult();
            public override async ValueTask ProcessAsync(HttpMessage message)
            {
                // Copy the SDK request body and headers so the fake service sees what would be sent.
                using var request = new HttpRequestMessage(new HttpMethod(message.Request.Method.Method), message.Request.Uri.ToUri());
                if (message.Request.Content != null)
                {
                    using var body = new MemoryStream();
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
                // Handle the request locally and pass the response back through the SDK pipeline.
                using HttpResponseMessage response = await this.SendAsync(request, message.CancellationToken);
                message.Response = new StorageResponse(response, await response.Content.ReadAsByteArrayAsync());
            }
            public void Dispose() { }
        }

        sealed class StorageResponse : Response
        {
            readonly Dictionary<string, string> headers;

            public StorageResponse(HttpResponseMessage response, byte[] body)
            {
                // Keep a copy of the response after the temporary HTTP response is disposed.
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
    }
}
