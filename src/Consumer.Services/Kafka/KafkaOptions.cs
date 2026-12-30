using System.ComponentModel.DataAnnotations;

namespace Consumer.Services.Kafka;

public sealed class KafkaOptions
{
    public const string SectionName = "Kafka";

    [Required]
    public string BootstrapServers { get; init; } = "localhost:9092";

    [Required]
    public string Topic { get; init; } = "messages";

    [Required]
    public string GroupId { get; init; } = "message-consumer-group";
}

public sealed record MessageEnvelope(Guid MessageId, string Sender, string Content, DateTimeOffset CreatedAtUtc);
