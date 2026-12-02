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
namespace DurableTask.AzureStorage.Http
{
    using System;
    using System.Linq;
    using Azure.Core;
    using Azure.Core.Pipeline;
    using DurableTask.AzureStorage.Storage;

    // Check source access before each request, including SDK retries.
    sealed class MigrationRequestPolicy : HttpPipelineSynchronousPolicy
    {
        readonly MigrationSasManager manager;
        readonly bool useDelegationVersion;

        public MigrationRequestPolicy(MigrationSasManager manager, bool useDelegationVersion = false)
        {
            this.manager = manager;
            this.useDelegationVersion = useDelegationVersion;
        }

        public override void OnSendingRequest(HttpMessage message)
        {
            this.manager.EnsureAccess();

            // Migration relies on this 30-second request timeout after SAS expiry.
            var uri = message.Request.Uri.ToUri();
            string[] parts = uri.Query.TrimStart('?').Split('&');
            string[] timeouts = parts.Where(part => part.StartsWith("timeout=", StringComparison.OrdinalIgnoreCase)).ToArray();

            // A single timeout=30 is already correct; retries can reuse this duration.
            if (timeouts.Length != 1 || timeouts[0] != "timeout=30")
            {
                // Remove old timeout values, preserve other query parameters, and add exactly one timeout=30.
                string query = string.Join("&", parts
                    .Where(part => part.Length > 0 && !part.StartsWith("timeout=", StringComparison.OrdinalIgnoreCase)));
                UriBuilder updated = new(uri)
                {
                    Query = query.Length == 0 ? "timeout=30" : query + "&timeout=30",
                };
                message.Request.Uri.Reset(updated.Uri);
            }
            if (this.useDelegationVersion)
            {
                message.Request.Headers.SetValue("x-ms-version", TableUserDelegationKey.ServiceVersion);
            }
        }
    }
}
