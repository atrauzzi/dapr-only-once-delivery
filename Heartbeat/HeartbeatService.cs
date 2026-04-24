using System.Text.Json;
using Contracts;
using Dapr.Client;

namespace Heartbeat;

public class HeartbeatService(DaprClient daprClient, ILogger<HeartbeatService> logger) : BackgroundService
{
    private const int Period = 2;
    
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(Period));
       
        while (await timer.WaitForNextTickAsync(stoppingToken))
        {
            var payload = new HeartbeatMessage(DateTimeOffset.UtcNow);
        
            var serializedPayload = JsonSerializer.SerializeToUtf8Bytes(payload, JsonOptions.DefaultJsonOptions);
            await daprClient.PublishByteEventAsync(ResourceNames.PubSub, ResourceNames.HeartbeatTopic, serializedPayload, cancellationToken: stoppingToken);
            
            logger.LogInformation("Heartbeat published at {Timestamp}", payload.Timestamp);
        }
    }
}
