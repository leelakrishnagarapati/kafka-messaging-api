using System.ComponentModel.DataAnnotations;

namespace Publisher.Api.Configuration;

public sealed class KafkaOptions
{
    public const string SectionName = "Kafka";

    [Required]
    public string BootstrapServers { get; init; } = "localhost:9092";

    [Required]
    public string Topic { get; init; } = "messages";

    [Range(1, 100)]
    public int Partitions { get; init; } = 3;

    [Range(1, 10)]
    public short ReplicationFactor { get; init; } = 1;
}
