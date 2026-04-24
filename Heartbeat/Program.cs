using Contracts;
using Dapr.Messaging.PublishSubscribe.Extensions;
using Heartbeat;
using ServiceDefaults;

var builder = WebApplication.CreateBuilder(args);

builder.AddServiceDefaults();

builder.Services.AddDaprClient((daprOptions) => daprOptions.UseJsonSerializationOptions(JsonOptions.DefaultJsonOptions));
builder.Services.AddDaprPubSubClient();
builder.Services.AddHostedService<HeartbeatService>();

var app = builder.Build();

app.MapDefaultEndpoints();

app.Run();
