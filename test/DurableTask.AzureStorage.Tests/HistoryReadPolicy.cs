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
    using System.Globalization;
    using System.Threading.Tasks;
    using Azure.Core;
    using Azure.Core.Pipeline;
    using Azure.Data.Tables;

    sealed class HistoryReadPolicy : HttpPipelinePolicy
    {
        readonly string pageSize;
        int pageNumber;

        public HistoryReadPolicy(int pageSize = 4)
        {
            this.pageSize = pageSize.ToString(CultureInfo.InvariantCulture);
        }

        public int ReadCount { get; private set; }

        public Func<int, Task> AfterPage { get; set; }

        public StorageAccountClientProvider CreateClientProvider()
        {
            string connectionString = TestHelpers.GetTestStorageAccountConnectionString();
            var options = new TableClientOptions();
            options.AddPolicy(this, HttpPipelinePosition.PerCall);
            return new StorageAccountClientProvider(
                StorageServiceClientProvider.ForBlob(connectionString),
                StorageServiceClientProvider.ForQueue(connectionString),
                StorageServiceClientProvider.ForTable(connectionString, options));
        }

        public override void Process(HttpMessage message, ReadOnlyMemory<HttpPipelinePolicy> pipeline)
            => ProcessNext(message, pipeline);

        public override async ValueTask ProcessAsync(HttpMessage message, ReadOnlyMemory<HttpPipelinePolicy> pipeline)
        {
            bool readHistory = message.Request.Method == RequestMethod.Get &&
                message.Request.Uri.Path.IndexOf("History", StringComparison.OrdinalIgnoreCase) >= 0;
            if (readHistory)
            {
                // Keep pages small so a few events are enough to trigger paging.
                message.Request.Uri.AppendQuery("$top", this.pageSize);
                this.ReadCount++;
            }

            await ProcessNextAsync(message, pipeline);

            if (readHistory && this.AfterPage != null && message.Response.Headers.Contains("x-ms-continuation-NextRowKey"))
            {
                await this.AfterPage(++this.pageNumber);
            }
        }
    }
}
