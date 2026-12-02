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
namespace DurableTask.AzureStorage.Storage
{
    using System;
    using System.Collections.Generic;
    using System.Diagnostics;
    using System.Linq;
    using System.Threading;
    using System.Threading.Tasks;
    using Azure;
    using Azure.Data.Tables;
    using Azure.Data.Tables.Models;
    using DurableTask.AzureStorage.Monitoring;

    class Table
    {
        const int MaxParallelBatchDeletes = 10;

        readonly AzureStorageClient azureStorageClient;
        readonly AzureStorageOrchestrationServiceStats stats;
        readonly TableServiceClient tableServiceClient;
        readonly TableClient originalTableClient;
        TableClient? cachedTableClient;

        // During migration we use a table client that relies on short-lived SAS tokens
        TableClient tableClient => Volatile.Read(ref this.cachedTableClient)
            ?? LazyInitializer.EnsureInitialized(ref this.cachedTableClient, () => this.azureStorageClient.GetTableClient(this.originalTableClient))!;

        public Table(AzureStorageClient azureStorageClient, TableServiceClient tableServiceClient, string tableName)
        {
            this.azureStorageClient = azureStorageClient;
            this.stats = this.azureStorageClient.Stats;

            this.tableServiceClient = tableServiceClient;
            this.originalTableClient = tableServiceClient.GetTableClient(tableName);
        }

        public string Name => this.originalTableClient.Name;

        internal Uri Uri => this.originalTableClient.Uri;

        public async Task<bool> CreateIfNotExistsAsync(CancellationToken cancellationToken = default)
        {
            // This management call needs the original credentials and an explicit access check.
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            // If we received null, then the response must have been a 409 (Conflict) and the table must already exist
            Response<TableItem> response = await this.originalTableClient.CreateIfNotExistsAsync(cancellationToken).DecorateFailure();
            return response != null;
        }

        public async Task<bool> DeleteIfExistsAsync(CancellationToken cancellationToken = default)
        {
            this.azureStorageClient.ThrowIfMigrationResourceDeletion();
            // If we received null, then the response must have been a 404 (NotFound) and the table must not exist
            Response response = await this.tableClient.DeleteAsync(cancellationToken).DecorateFailure();
            return response != null;
        }

        public async Task<bool> ExistsAsync(CancellationToken cancellationToken = default)
        {
            // Checking existence only reads data, so migration credentials are not needed.
            // TODO: Re-evaluate the use of an "Exists" method as it was intentional omitted from the client API
            List<TableItem> tables = await this.tableServiceClient
                .QueryAsync(filter: $"TableName eq '{this.Name}'", cancellationToken: cancellationToken)
                .DecorateFailure()
                .ToListAsync(cancellationToken);

            return tables.Count > 0;
        }

        public async Task DeleteAsync(CancellationToken cancellationToken = default)
        {
            this.azureStorageClient.ThrowIfMigrationResourceDeletion();
            await this.tableClient.DeleteAsync(cancellationToken).DecorateFailure();
        }

        public async Task ReplaceEntityAsync<T>(T tableEntity, ETag ifMatch, CancellationToken cancellationToken = default) where T : ITableEntity
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            await this.tableClient.UpdateEntityAsync(tableEntity, ifMatch, TableUpdateMode.Replace, cancellationToken).DecorateFailure();
            this.stats.TableEntitiesWritten.Increment();
        }

        public async Task DeleteEntityAsync<T>(T tableEntity, ETag ifMatch = default, CancellationToken cancellationToken = default) where T : ITableEntity
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            await this.tableClient.DeleteEntityAsync(tableEntity.PartitionKey, tableEntity.RowKey, ifMatch, cancellationToken).DecorateFailure();
            this.stats.TableEntitiesWritten.Increment();
        }

        public async Task<Response> InsertEntityAsync<T>(T tableEntity, CancellationToken cancellationToken = default) where T : ITableEntity
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            Response result = await this.tableClient.AddEntityAsync(tableEntity, cancellationToken).DecorateFailure();
            this.stats.TableEntitiesWritten.Increment();
            return result;
        }

        public async Task<Response> MergeEntityAsync<T>(T tableEntity, ETag ifMatch, CancellationToken cancellationToken = default) where T : ITableEntity
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            Response result = await this.tableClient.UpdateEntityAsync(tableEntity, ifMatch, TableUpdateMode.Merge, cancellationToken).DecorateFailure();
            this.stats.TableEntitiesWritten.Increment();
            return result;
        }

        public async Task InsertOrMergeEntityAsync<T>(T tableEntity, CancellationToken cancellationToken = default) where T : ITableEntity
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            await this.tableClient.UpsertEntityAsync(tableEntity, TableUpdateMode.Merge, cancellationToken).DecorateFailure();
            this.stats.TableEntitiesWritten.Increment();
        }

        public async Task InsertOrReplaceEntityAsync<T>(T tableEntity, CancellationToken cancellationToken = default) where T : ITableEntity
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            await this.tableClient.UpsertEntityAsync(tableEntity, TableUpdateMode.Replace, cancellationToken).DecorateFailure();
            this.stats.TableEntitiesWritten.Increment();
        }

        public async Task<TableTransactionResults> DeleteBatchAsync<T>(IEnumerable<T> entityBatch, CancellationToken cancellationToken = default) where T : ITableEntity
        {
            return await this.ExecuteBatchAsync(entityBatch, item => new TableTransactionAction(TableTransactionActionType.Delete, item), cancellationToken: cancellationToken);
        }

        /// <summary>
        /// Deletes entities in parallel batches of up to 100. Each batch is an atomic transaction,
        /// but multiple batches are submitted concurrently for improved throughput.
        /// Concurrency is limited to <see cref="MaxParallelBatchDeletes"/> concurrent batch transactions
        /// to avoid overwhelming storage and starving other operations.
        /// If a batch fails because an entity was already deleted (404/EntityNotFound),
        /// it falls back to individual deletes for that batch, skipping already-deleted entities.
        /// </summary>
        public async Task<TableTransactionResults> DeleteBatchParallelAsync<T>(
            IReadOnlyList<T> entityBatch,
            CancellationToken cancellationToken = default) where T : ITableEntity
        {
            if (entityBatch.Count == 0)
            {
                return new TableTransactionResults(Array.Empty<Response>(), TimeSpan.Zero, 0);
            }

            const int batchSize = 100;
            int chunkCount = (entityBatch.Count + batchSize - 1) / batchSize;
            var chunks = new List<List<TableTransactionAction>>(chunkCount);

            var currentChunk = new List<TableTransactionAction>(batchSize);
            foreach (T entity in entityBatch)
            {
                currentChunk.Add(new TableTransactionAction(TableTransactionActionType.Delete, entity));
                if (currentChunk.Count == batchSize)
                {
                    chunks.Add(currentChunk);
                    currentChunk = new List<TableTransactionAction>(batchSize);
                }
            }

            if (currentChunk.Count > 0)
            {
                chunks.Add(currentChunk);
            }

            var resultsBuilder = new TableTransactionResultsBuilder();
            using var semaphore = new SemaphoreSlim(MaxParallelBatchDeletes);

            var stopwatch = Stopwatch.StartNew();
            TableTransactionResults[] allResults = await Task.WhenAll(
                chunks.Select(async chunk =>
                {
                    await semaphore.WaitAsync(cancellationToken);
                    try
                    {
                        return await this.ExecuteBatchWithFallbackAsync(chunk, cancellationToken);
                    }
                    finally
                    {
                        semaphore.Release();
                    }
                }));
            stopwatch.Stop();

            foreach (TableTransactionResults result in allResults)
            {
                resultsBuilder.Add(result);
            }

            TableTransactionResults aggregatedResults = resultsBuilder.ToResults();
            return new TableTransactionResults(aggregatedResults.Responses, stopwatch.Elapsed, aggregatedResults.RequestCount);
        }

        /// <summary>
        /// Executes a batch transaction. If it fails due to an entity not found (404),
        /// falls back to individual delete operations, skipping entities that are already gone.
        /// </summary>
        async Task<TableTransactionResults> ExecuteBatchWithFallbackAsync(
            List<TableTransactionAction> batch,
            CancellationToken cancellationToken)
        {
            try
            {
                return await this.ExecuteBatchAsync(batch, cancellationToken);
            }
            catch (DurableTaskStorageException ex) when (ex.HttpStatusCode == 404)
            {
                // One or more entities in the batch were already deleted.
                // Fall back to individual deletes, skipping 404s.
                // Count the failed batch attempt as 1 storage request.
                TableTransactionResults fallbackResults = await this.DeleteEntitiesIndividuallyAsync(batch, cancellationToken);
                return new TableTransactionResults(
                    fallbackResults.Responses,
                    fallbackResults.Elapsed,
                    fallbackResults.RequestCount + 1);
            }
            catch (RequestFailedException ex) when (ex.Status == 404)
            {
                TableTransactionResults fallbackResults = await this.DeleteEntitiesIndividuallyAsync(batch, cancellationToken);
                return new TableTransactionResults(
                    fallbackResults.Responses,
                    fallbackResults.Elapsed,
                    fallbackResults.RequestCount + 1);
            }
        }

        async Task<TableTransactionResults> DeleteEntitiesIndividuallyAsync(
            List<TableTransactionAction> batch,
            CancellationToken cancellationToken)
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            var responses = new List<Response>();
            var stopwatch = Stopwatch.StartNew();
            int requestCount = 0;

            foreach (TableTransactionAction action in batch)
            {
                requestCount++;
                try
                {
                    Response response = await this.tableClient.DeleteEntityAsync(
                        action.Entity.PartitionKey,
                        action.Entity.RowKey,
                        action.Entity.ETag,
                        cancellationToken).DecorateFailure();
                    responses.Add(response);
                    this.stats.TableEntitiesWritten.Increment();
                }
                catch (DurableTaskStorageException ex) when (ex.HttpStatusCode == 404)
                {
                    // Entity already deleted; skip.
                }
                catch (RequestFailedException ex) when (ex.Status == 404)
                {
                    // Entity already deleted; skip.
                }
            }

            stopwatch.Stop();
            return new TableTransactionResults(responses, stopwatch.Elapsed, requestCount);
        }

        public async Task<TableTransactionResults> InsertOrMergeBatchAsync<T>(IEnumerable<T> entityBatch, CancellationToken cancellationToken = default) where T : ITableEntity
        {
            TableTransactionResults results = await this.ExecuteBatchAsync(entityBatch, item => new TableTransactionAction(TableTransactionActionType.UpsertMerge, item), cancellationToken: cancellationToken);

            if (results.Responses.Count > 0)
            {
                this.stats.TableEntitiesWritten.Increment(results.Responses.Count);
            }

            return results;
        }

        async Task<TableTransactionResults> ExecuteBatchAsync<T>(
            IEnumerable<T> entityBatch,
            Func<T, TableTransactionAction> batchOperation,
            int batchSize = 100,
            CancellationToken cancellationToken = default) where T : ITableEntity
        {
            if (batchSize > 100)
            {
                throw new ArgumentOutOfRangeException(nameof(batchSize), "Table storage does not support batch sizes greater than 100.");
            }

            var resultsBuilder = new TableTransactionResultsBuilder();
            var batch = new List<TableTransactionAction>(batchSize);

            foreach (T entity in entityBatch)
            {
                batch.Add(batchOperation(entity));
                if (batch.Count == batchSize)
                {
                    resultsBuilder.Add(await this.ExecuteBatchAsync(batch, cancellationToken));
                    batch.Clear();
                }
            }

            if (batch.Count > 0)
            {
                resultsBuilder.Add(await this.ExecuteBatchAsync(batch, cancellationToken));
            }

            return resultsBuilder.ToResults();
        }

        public async Task<TableTransactionResults> ExecuteBatchAsync(IEnumerable<TableTransactionAction> batchOperation, CancellationToken cancellationToken = default)
        {
            await this.azureStorageClient.EnsureAccessAsync(cancellationToken).ConfigureAwait(false);
            var stopwatch = new Stopwatch();

            Response<IReadOnlyList<Response>> response = await this.tableClient.SubmitTransactionAsync(batchOperation, cancellationToken).DecorateFailure();
            IReadOnlyList<Response> batchResults = response.Value;

            stopwatch.Stop();

            this.stats.TableEntitiesWritten.Increment(batchResults.Count);

            return new TableTransactionResults(batchResults, stopwatch.Elapsed);
        }

        public TableQueryResponse<T> ExecuteQueryAsync<T>(
            string? filter = null,
            int? maxPerPage = null,
            IEnumerable<string>? select = null,
            CancellationToken cancellationToken = default) where T : class, ITableEntity, new()
        {
            // During migration, we can still use the original credentials to perform reads (but not writes).
            // Using them here avoids wrapping lazy pages to initialize SAS.
            // Other async reads, such as blob downloads, can await that initialization directly.
            return new TableQueryResponse<T>(
                this.originalTableClient.QueryAsync<T>(filter, maxPerPage, select, cancellationToken).DecorateFailure(),
                this.stats);
        }
    }
}
