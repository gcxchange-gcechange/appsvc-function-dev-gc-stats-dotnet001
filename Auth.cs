using Azure.Core;
using Azure.Identity;
using Azure.Monitor.Query.Logs;
using Azure.Security.KeyVault.Secrets;
using Azure.Storage.Blobs;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;
using Microsoft.Graph;
using Microsoft.Kiota.Http.HttpClientLibrary.Middleware.Options;

namespace GCStats
{
    static class Auth
    {
        private static GraphServiceClient? _graphClient;
        private static DateTimeOffset _graphCreatedAt;
        private static readonly object _graphLock = new object();

        private static LogsQueryClient? _logsClient;
        private static DateTimeOffset _logsCreatedAt;
        private static readonly object _logsLock = new object();

        private static readonly TimeSpan _maxAge = TimeSpan.FromHours(23);

        public static GraphServiceClient GetGraphServiceClient(ILogger log)
        {
            if (_graphClient != null)
                return _graphClient;

            lock (_graphLock)
            {
                if (_graphClient == null || DateTimeOffset.UtcNow - _graphCreatedAt >= _maxAge)
                {
                    _graphClient = BuildGraphServiceClient(log);
                    _graphCreatedAt = DateTimeOffset.UtcNow;
                }
            }

            return _graphClient;
        }

        public static LogsQueryClient GetLogsQueryClient(ILogger log)
        {
            if (_logsClient != null)
                return _logsClient;

            lock (_logsLock)
            {
                if (_logsClient == null || DateTimeOffset.UtcNow - _logsCreatedAt >= _maxAge)
                {
                    _logsClient = BuildLogsQueryClient(log);
                    _logsCreatedAt = DateTimeOffset.UtcNow;
                }
            }

            return _logsClient;
        }

        private static GraphServiceClient BuildGraphServiceClient(ILogger log)
        {
            IConfiguration config = new ConfigurationBuilder()
           .AddJsonFile("appsettings.json", optional: true, reloadOnChange: true)
           .AddEnvironmentVariables()
           .Build();

            var scopes = new string[] { "https://graph.microsoft.com/.default" };
            var keyVaultUrl = GetAppSetting("keyVaultUrl", log, config);
            var secretName = GetAppSetting("secretName", log, config);
            var tenantId = GetAppSetting("tenantId", log, config);
            var clientId = GetAppSetting("clientId", log, config);

            SecretClientOptions options = new SecretClientOptions()
            {
                Retry =
                {
                    Delay = TimeSpan.FromSeconds(2),
                    MaxDelay = TimeSpan.FromSeconds(60),
                    MaxRetries = 8,
                    Mode = RetryMode.Exponential
                }
            };

            SecretClient client;
            KeyVaultSecret secret;

            try
            {
                var isLocal = GetAppSetting("isLocal", log, config, false);
                client = new SecretClient(new Uri(keyVaultUrl), isLocal == "true" ? new AzureCliCredential() : new DefaultAzureCredential(), options);
                secret = client.GetSecret(secretName);
            }
            catch (Exception ex)
            {
                log.LogError(ex.ToString());
                throw;
            }

            var optionsToken = new TokenCredentialOptions
            {
                AuthorityHost = AzureAuthorityHosts.AzurePublicCloud
            };

            var clientSecretCredential = new ClientSecretCredential(tenantId, clientId, secret.Value, optionsToken);
            var maxRetries = 10;

            var retryOption = new RetryHandlerOption { MaxRetry = maxRetries };

            var handlers = GraphClientFactory.CreateDefaultHandlers().ToList();
            var index = handlers.FindIndex(h => h is Microsoft.Kiota.Http.HttpClientLibrary.Middleware.RetryHandler);

            handlers[index] = new Microsoft.Kiota.Http.HttpClientLibrary.Middleware.RetryHandler(retryOption);
            handlers.Insert(index + 1, new RetryLoggingHandler(log, maxRetries));

            var httpClient = GraphClientFactory.Create(handlers);

            var graphClient = new GraphServiceClient(httpClient, clientSecretCredential, scopes);

            return graphClient;
        }

        private static LogsQueryClient BuildLogsQueryClient(ILogger log)
        {
            try
            {
                IConfiguration config = new ConfigurationBuilder()
               .AddJsonFile("appsettings.json", optional: true, reloadOnChange: true)
               .AddEnvironmentVariables()
               .Build();

                var tenantId = GetAppSetting("tenantId", log, config);
                var clientId = GetAppSetting("clientId", log, config);
                var secretName = GetAppSetting("secretName", log, config);
                var keyVaultUrl = GetAppSetting("keyVaultUrl", log, config);
                var isLocal = GetAppSetting("isLocal", log, config, false);

                var secretClient = new SecretClient(new Uri(keyVaultUrl), isLocal == "true" ? new AzureCliCredential() : new DefaultAzureCredential());

                KeyVaultSecret secret = secretClient.GetSecret(secretName);

                var credential = new ClientSecretCredential(tenantId, clientId, secret.Value);
                var logsQueryClient = new LogsQueryClient(credential);

                return logsQueryClient;
            }
            catch (Exception ex)
            {
                log.LogError(ex.ToString());
                throw;
            }
        }

        public static async Task<SqlConnection> BuildSqlConnection(ILogger log, IConfiguration config)
        {
            try
            {
                var warehouseServer = GetAppSetting("fabricWarehouseServer", log, config);
                var warehouseDatabase = GetAppSetting("fabricWarehouseDatabase", log, config);
                var isLocal = GetAppSetting("isLocal", log, config, false);

                // requires TCP 1433
                var connectionString =
                $"Server=tcp:{warehouseServer},1433;" +
                $"Initial Catalog={warehouseDatabase};" +
                "TrustServerCertificate=False;" +
                "Encrypt=True;";

                var connection = new SqlConnection(connectionString);

                var tokenCredential = isLocal == "true" ? (TokenCredential)new AzureCliCredential() : new ManagedIdentityCredential();

                var tokenContext = new TokenRequestContext(new[] { "https://database.windows.net/.default" });
                var accessToken = await tokenCredential.GetTokenAsync(tokenContext, CancellationToken.None);

                connection.AccessToken = accessToken.Token;

                await connection.OpenAsync();

                log.LogInformation("Connected to SQL Server: {server}, Database: {database}", warehouseServer, warehouseDatabase);

                return connection;
            } 
            catch (Exception ex)
            {
                log.LogError(ex.ToString());
                throw;
            }
        }

        public static async Task<BlobClient> GetBlobClient(string containerName, string blobName, ILogger log, IConfiguration config)
        {
            try
            {
                var storageAccountUrl = GetAppSetting("storageAccountUrl", log, config);
                var isLocal = GetAppSetting("isLocal", log, config, false);

                var blobServiceClient = new BlobServiceClient(new Uri(storageAccountUrl), isLocal == "true" ? new AzureCliCredential() : new DefaultAzureCredential());
                var containerClient = blobServiceClient.GetBlobContainerClient(containerName);

                await containerClient.CreateIfNotExistsAsync(Azure.Storage.Blobs.Models.PublicAccessType.None);

                return containerClient.GetBlobClient(blobName);
            }
            catch (Exception ex)
            {
                log.LogError(ex.ToString());
                throw;
            }
        }

        public static string GetAppSetting(string settingName, ILogger log, IConfiguration config, bool isMandatory = true)
        {
            var value = config[settingName];

            if (value == null && isMandatory)
            {
                var msg = $"{settingName} is missing from the environment variables or local.settings.json";
                log.LogError(msg);
                throw new MissingFieldException(msg);
            }

            return value ?? string.Empty;
        }

        public static string GetSecretValue(string secretName, ILogger log, IConfiguration config, string? keyVaultUrl = default)
        {
            var isLocal = GetAppSetting("isLocal", log, config, false);
            var vaultUrl = GetAppSetting(keyVaultUrl ?? "keyVaultUrl", log, config);
            var secName = GetAppSetting(secretName, log, config);

            var options = new SecretClientOptions()
            {
                Retry =
                {
                    Delay = TimeSpan.FromSeconds(2),
                    MaxDelay = TimeSpan.FromSeconds(60),
                    MaxRetries = 8,
                    Mode = RetryMode.Exponential
                }
            };

            var client = new SecretClient(new Uri(vaultUrl), isLocal == "true" ? new AzureCliCredential() : new DefaultAzureCredential(), options);
            var secret = client.GetSecret(secName);

            return secret.Value.Value;
        }
    }

    public class RetryLoggingHandler : DelegatingHandler
    {
        private readonly ILogger _log;
        private readonly int _maxRetries;

        public RetryLoggingHandler(ILogger log, int maxRetries)
        {
            _log = log;
            _maxRetries = maxRetries;
        }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var retry = request.Headers.TryGetValues("Retry-Attempt", out var values) ? int.Parse(values.Last()) : 0;

            var response = await base.SendAsync(request, cancellationToken);

            if ((int)response.StatusCode is 429 or 503 or 504)
                _log.LogWarning($"Graph returned {response.StatusCode} on retry {retry} of {_maxRetries} (0 = original request). Retry-After: {response.Headers.RetryAfter?.ToString() ?? "none"}");

            return response;
        }
    }
}
