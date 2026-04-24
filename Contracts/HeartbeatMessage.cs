namespace Contracts;

public record HeartbeatMessage(DateTimeOffset Timestamp)
{
    public Guid Id { get; init; } = Guid.CreateVersion7();
}
