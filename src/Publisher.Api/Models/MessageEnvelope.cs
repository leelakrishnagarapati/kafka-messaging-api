namespace Publisher.Api.Models;

/// <summary>The payload written to Kafka and read by the consumer.</summary>
public sealed record MessageEnvelope(Guid MessageId, string Sender, string Content, DateTimeOffset CreatedAtUtc);
