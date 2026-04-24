namespace Contracts;

public record BatchMessage
{
    public required string Hash { get; init; }

    public required IList<HeartbeatMessage> Events { get; init; }
}