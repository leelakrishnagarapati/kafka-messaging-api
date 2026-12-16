using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.Extensions.Options;
using Publisher.Api.Configuration;

namespace Publisher.Api.Services;

/// <summary>Connects to Kafka at startup and creates the topic if it does not exist.</summary>
public sealed class KafkaTopicInitializer(IOptions<KafkaOptions> options, ILogger<KafkaTopicInitializer> logger) : IHostedService
{
    private readonly KafkaOptions _options = options.Value;

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = _options.BootstrapServers }).Build();

        try
        {
            await admin.CreateTopicsAsync(
            [
                new TopicSpecification
                {
                    Name = _options.Topic,
                    NumPartitions = _options.Partitions,
                    ReplicationFactor = _options.ReplicationFactor,
                    Configs = new Dictionary<string, string> { ["retention.ms"] = TimeSpan.FromDays(7).TotalMilliseconds.ToString("0") }
                }
            ]);
            logger.LogInformation("Created Kafka topic {Topic} ({Partitions} partitions)", _options.Topic, _options.Partitions);
        }
        catch (CreateTopicsException ex) when (ex.Results.All(r => r.Error.Code == ErrorCode.TopicAlreadyExists))
        {
            logger.LogInformation("Kafka topic {Topic} already exists", _options.Topic);
        }
        catch (Exception ex)
        {
            // Don't block startup: the broker may come up later.
            logger.LogError(ex, "Could not create Kafka topic {Topic} on {Servers}", _options.Topic, _options.BootstrapServers);
        }
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
