using Contracts;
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

// note: This is necessary because this service does not do bulk subscribe.
app.UseCloudEvents();
app.UseEndpoints((endpoints) =>
{
    endpoints.MapSubscribeHandler();
});

app
    .MapPost("batches", async (
        [FromServices] DaprClient daprClient,
        [FromServices] ILogger<BatchMessage> logger,
        [FromBody] BatchMessage batch
    ) =>
    {
        var dedupeKey = $"batch:{batch.Hash}";

        // note: The Processor stamps each batch with a deterministic hash of the
        // sorted event ids, so a redelivery of the same set produces the same key.
        var seen = await daprClient.GetStateAsync<string?>(ResourceNames.StateStore, dedupeKey);
        if (seen is not null)
        {
            logger.LogInformation("Duplicate batch {Hash} ({Count} events) — skipping", batch.Hash, batch.Events.Count);
            
            return;
        }

        await daprClient.SaveStateAsync(ResourceNames.StateStore, dedupeKey, batch.Hash);

        logger.LogInformation("Applied batch {Hash} ({Count} events)", batch.Hash, batch.Events.Count);
    })
    .WithTopic(ResourceNames.PubSub, ResourceNames.BatchesTopic);

app.Run();
