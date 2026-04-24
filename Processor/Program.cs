using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Contracts;
using Dapr.AspNetCore;
using Dapr.Client;
using Dapr.Messaging.PublishSubscribe.Extensions;
using Microsoft.AspNetCore.Mvc;
using ServiceDefaults;
using JsonOptions = Contracts.JsonOptions;

var builder = WebApplication.CreateBuilder(args);

builder.AddServiceDefaults();

builder.Services.AddDaprClient((daprOptions) => daprOptions.UseJsonSerializationOptions(JsonOptions.DefaultJsonOptions));
builder.Services.AddDaprPubSubClient();

var app = builder.Build();

app.UseRouting();
app.MapDefaultEndpoints();

app.UseEndpoints((endpoints) =>
{
    endpoints.MapSubscribeHandler();
});

app
    .MapPost("heartbeat", async (
        [FromServices] DaprClient daprClient,
        [FromServices] ILogger<HeartbeatMessage> logger, 
        [FromBody] BulkSubscribeMessage<HeartbeatMessage> bulkMessage
    ) =>
    {
        logger.LogInformation("Received {Count} heartbeat message(s)", bulkMessage.Entries.Count);

        // note: Prepare acknowledgements for each message in the batch.
        var responses = bulkMessage.Entries.Select((entry) => (
            entry.Event,
            Acknowledgement: new BulkSubscribeAppResponseEntry(entry.EntryId, BulkSubscribeAppResponseStatus.SUCCESS)
        )).ToList();
        
        // note: Create deterministic hash from all Event.Id values
        var sortedIds = responses.Select(r => r.Event.Id).OrderBy(id => id).ToList();
        var concatenatedIds = string.Join("|", sortedIds);
        var hashBytes = SHA256.HashData(Encoding.UTF8.GetBytes(concatenatedIds));
        var hash = Convert.ToHexString(hashBytes);

        var payload = new BatchMessage
        {
            // note: Downstream consumers will be able to use this hash to dedupe.
            Hash = hash,
            Events = responses.Select((response) => response.Event).ToList(),
        };
        
        var serializedPayload = JsonSerializer.SerializeToUtf8Bytes(payload, JsonOptions.DefaultJsonOptions);
        await daprClient.PublishByteEventAsync(ResourceNames.PubSub, ResourceNames.BatchesTopic, serializedPayload);

        // note: The current batch is only acknowledged after a successful publish.
        return new BulkSubscribeAppResponse(responses.Select((pair) => pair.Acknowledgement).ToList());
        
        // note: It will be up to the downstream processor to ensure idempotency.
    })
    .WithTopic(ResourceNames.PubSub, ResourceNames.HeartbeatTopic)
    .WithBulkSubscribe(new()
    {
        MaxMessagesCount = 10,
        MaxAwaitDurationMs = 10000,
        TopicName = ResourceNames.HeartbeatTopic,
    });

app.Run();
