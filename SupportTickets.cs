using Microsoft.AspNetCore.DataProtection;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Azure.Functions.Worker;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;
using Parquet;
using Parquet.Schema;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;

namespace GCStats
{
    public class SupportTickets : IJob
    {
        private readonly ILogger<SupportTickets> _logger;
        private readonly IConfiguration _config;
        private readonly IHttpClientFactory _httpClientFactory;
        private readonly JobQueue _queue;

        public string Name => "SupportTickets";

        public const string TicketsContainerName = "tickets";

        public SupportTickets(ILogger<SupportTickets> logger, IConfiguration config, IHttpClientFactory httpClientFactory, JobQueue queue)
        {
            _logger = logger;
            _config = config;
            _httpClientFactory = httpClientFactory;
            _queue = queue;
        }

        [Function("Timer_SupportTickets")]
        public Task Schedule([TimerTrigger(Globals.TimerStartTime)] TimerInfo timer) => _queue.EnqueueJobAsync(Name);

        public async Task RunAsync(CancellationToken ct)
        {
            _logger.LogInformation($"{Name} executed at: {DateTime.UtcNow}");

            var blobName = await StreamSupportTicketsToBlobAsync(ct);

            _logger.LogInformation($"BlobName: {blobName}");    

            await _queue.SendAsync("process-support-tickets", blobName);
        }

        public async Task<string> StreamSupportTicketsToBlobAsync(CancellationToken ct)
        {

            int page = 1;
            int perPage = 100;

            var snapshotDate = DateTime.UtcNow.Date;

            HttpClient client = _httpClientFactory.CreateClient();

            //get the key n domain
            var domain = Auth.GetAppSetting("freshDeskDomain", _logger, _config);
            var freshDeskAPIKey = Auth.GetSecretValue("freshDeskAPISecretName", _logger, _config);

            //convert key 
            string auth = Convert.ToBase64String(Encoding.UTF8.GetBytes($"{freshDeskAPIKey}:X"));

            client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Basic", auth);
            client.DefaultRequestHeaders.Accept.Add(new MediaTypeWithQualityHeaderValue("application/json"));

            // Define the fields for the parquet file
            var ticketIdField = new DataField<int>("TicketId");
            var productIdField = new DataField<int?>("ProductId");
            var subjectField = new DataField<string?>("Subject");
            var statusField = new DataField<string?>("Status");
            var createdAtField = new DataField<DateTime>("CreatedAt");
            var resolutionCodeField = new DataField<string>("ResolutionCode");
            var subTypesField = new DataField<string>("SubTypes");
            var snapshotDateField = new DataField<DateTime>("SnapshotDate");
            var updatedAtField = new DataField<DateTime?>("UpdatedAt");
            var dueByField = new DataField<DateTime?>("DueBy");
            var frDueByField = new DataField<DateTime?>("FrDueBy");

            // Create the schema
            var ticketsSchema = new ParquetSchema(ticketIdField, productIdField, subjectField, statusField,  createdAtField, resolutionCodeField, subTypesField, snapshotDateField, updatedAtField, dueByField, frDueByField);

            //Create the buffers (rows)

            var ticketIdFieldBuffer = new List<int>(Globals.RowGroupBatchSize);
            var productIdFieldBuffer = new List<int?>(Globals.RowGroupBatchSize);
            var subjectFieldBuffer = new List<string?>(Globals.RowGroupBatchSize);
            var statusFieldBuffer = new List<string?>(Globals.RowGroupBatchSize);
            var createdAtFieldBuffer = new List<DateTime?>(Globals.RowGroupBatchSize);
            var resolutionCodeFieldBuffer = new List<string?>(Globals.RowGroupBatchSize);
            var subTypesFieldBuffer = new List<string?>(Globals.RowGroupBatchSize);
            var snapshotDateBuffer = new List<DateTime>(Globals.RowGroupBatchSize);
            var updatedAtFieldBuffer = new List<DateTime?>(Globals.RowGroupBatchSize);
            var dueByFieldBuffer = new List<DateTime?>(Globals.RowGroupBatchSize);
            var frDueByFieldBuffer = new List<DateTime?>(Globals.RowGroupBatchSize);


            var blobName = $"{TicketsContainerName}-{DateTime.UtcNow.ToString(Globals.BlobDateFormat)}.parquet";

            var blobClient = await Auth.GetBlobClient(TicketsContainerName, blobName, _logger, _config);


            using var blobStream = await blobClient.OpenWriteAsync(overwrite: true);

            await using var supporTicketsWriter = await ParquetWriter.CreateAsync(ticketsSchema, blobStream, Globals.ParquetOptions);

            while (true)
            {
                string url = $"{domain}per_page={perPage}&page={page}";
              
  
                //Get the data
                HttpResponseMessage response = await client.GetAsync(url, ct);

                string responseBody = await response.Content.ReadAsStringAsync(ct);
                response.EnsureSuccessStatusCode();
                _logger.LogInformation($"ResponseBody: {responseBody}");

                using JsonDocument doc = JsonDocument.Parse(responseBody);
                int count = doc.RootElement.GetArrayLength();

 

                // Stop when there are no more tickets
                if (count == 0)
                    break;

                //Populate buffers from the API Response
                foreach (JsonElement item in doc.RootElement.EnumerateArray())
                {

                    {
                        ticketIdFieldBuffer.Add(item.GetProperty("id").GetInt32());
                        productIdFieldBuffer.Add(item.GetProperty("product_id").ValueKind == JsonValueKind.Null ? null : item.GetProperty("product_id").GetInt32());
                        subjectFieldBuffer.Add(item.GetProperty("subject").ValueKind == JsonValueKind.Null ? null : item.GetProperty("subject").ToString());
                        statusFieldBuffer.Add(item.GetProperty("status").ValueKind == JsonValueKind.Null ? null : item.GetProperty("status").ToString());
                        createdAtFieldBuffer.Add(DateTime.Parse(item.GetProperty("created_at").GetString()!));
                        resolutionCodeFieldBuffer.Add(item.GetProperty("custom_fields").GetProperty("cf_resolution_code").ValueKind == JsonValueKind.Null ? null : item.GetProperty("custom_fields").GetProperty("cf_resolution_code").ToString());
                        subTypesFieldBuffer.Add(item.GetProperty("custom_fields").GetProperty("cf_sub_types").ValueKind == JsonValueKind.Null ? null : item.GetProperty("custom_fields").GetProperty("cf_sub_types").ToString());
                        snapshotDateBuffer.Add(snapshotDate);
                        updatedAtFieldBuffer.Add(item.GetProperty("updated_at").ValueKind == JsonValueKind.Null ? null : DateTime.Parse(item.GetProperty("updated_at").GetString()!));
                        dueByFieldBuffer.Add(item.GetProperty("due_by").ValueKind == JsonValueKind.Null ? null : DateTime.Parse(item.GetProperty("due_by").GetString()!));
                        frDueByFieldBuffer.Add(item.GetProperty("fr_due_by").ValueKind == JsonValueKind.Null ? null : DateTime.Parse(item.GetProperty("fr_due_by").GetString()!));
                    }

                    if (ticketIdFieldBuffer.Count >= Globals.RowGroupBatchSize)
                    {
                        await FlushBatchAsync();
                    }

                }
                

                page++;
            }
            await FlushBatchAsync();


            async Task FlushBatchAsync ()

            {

                if (ticketIdFieldBuffer.Count == 0)
                    return;

                using var ticketWriter = supporTicketsWriter.CreateRowGroup();

                await ticketWriter.WriteAsync<int>(ticketIdField, ticketIdFieldBuffer.ToArray());
                await ticketWriter.WriteAsync<int>(productIdField, productIdFieldBuffer.ToArray());
                await ticketWriter.WriteAsync(subjectField, subjectFieldBuffer);
                await ticketWriter.WriteAsync(statusField, statusFieldBuffer);
                await ticketWriter.WriteAsync<DateTime>(createdAtField, createdAtFieldBuffer.ToArray().AsMemory());
                await ticketWriter.WriteAsync(resolutionCodeField, resolutionCodeFieldBuffer);
                await ticketWriter.WriteAsync(subTypesField, subTypesFieldBuffer);
                await ticketWriter.WriteAsync<DateTime>(snapshotDateField, snapshotDateBuffer.ToArray().AsMemory());
                await ticketWriter.WriteAsync<DateTime>(updatedAtField, updatedAtFieldBuffer.ToArray().AsMemory());
                await ticketWriter.WriteAsync<DateTime>(dueByField, dueByFieldBuffer.ToArray().AsMemory());
                await ticketWriter.WriteAsync<DateTime>(frDueByField, frDueByFieldBuffer.ToArray().AsMemory());

                ticketIdFieldBuffer.Clear();
                productIdFieldBuffer.Clear();
                subjectFieldBuffer.Clear();
                statusFieldBuffer.Clear();
                createdAtFieldBuffer.Clear();
                resolutionCodeFieldBuffer.Clear();
                subTypesFieldBuffer.Clear();
                snapshotDateBuffer.Clear();
                updatedAtFieldBuffer.Clear();
                dueByFieldBuffer.Clear();
                frDueByFieldBuffer.Clear();

            }


            return blobName;


        }     
    }
}
