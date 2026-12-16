using System.Text.Json;
using Confluent.Kafka;
using Microsoft.Extensions.Options;
using Publisher.Api.Configuration;
using Publisher.Api.Interfaces;
using Publisher.Api.Models;

namespace Publisher.Api.Services;

public sealed class KafkaMessagePublisher : IMessagePublisher, IDisposable
{
    private readonly IProducer<string, string> _producer;
    private readonly KafkaOptions _options;
    private readonly ILogger<KafkaMessagePublisher> _logger;

    public KafkaMessagePublisher(IOptions<KafkaOptions> options, ILogger<KafkaMessagePublisher> logger)
    {
        _options = options.Value;
        _logger = logger;

        var config = new ProducerConfig
        {
            BootstrapServers = _options.BootstrapServers,
            Acks = Acks.All,
            EnableIdempotence = true,
            MessageTimeoutMs = 15000
        };

        _producer = new ProducerBuilder<string, string>(config)
            .SetErrorHandler((_, e) => _logger.LogError("Kafka producer error: {Reason}", e.Reason))
            .Build();
    }

    public async Task<DeliveryResult<string, string>> PublishAsync(MessageEnvelope message, CancellationToken cancellationToken)
    {
        // Keying by sender keeps one sender's messages ordered within a partition.
        var kafkaMessage = new Message<string, string>
        {
            Key = message.Sender,
            Value = JsonSerializer.Serialize(message)
        };

        var result = await _producer.ProduceAsync(_options.Topic, kafkaMessage, cancellationToken);
        _logger.LogInformation("Published {MessageId} to {Topic} [{Partition}] @ {Offset}",
            message.MessageId, result.Topic, result.Partition.Value, result.Offset.Value);
        return result;
    }

    public void Dispose()
    {
        _producer.Flush(TimeSpan.FromSeconds(5));
        _producer.Dispose();
    }
}
