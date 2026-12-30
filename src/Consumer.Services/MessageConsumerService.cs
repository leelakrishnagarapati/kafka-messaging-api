using System.Text.Json;
using Confluent.Kafka;
using Consumer.Services.Kafka;
using Microsoft.Extensions.Options;

namespace Consumer.Services;

/// <summary>Owns the Kafka consume loop and offset commits; storage is delegated to <see cref="IMessageHandler"/>.</summary>
public sealed class MessageConsumerService(
    IOptions<KafkaOptions> options,
    IServiceScopeFactory scopeFactory,
    ILogger<MessageConsumerService> logger) : BackgroundService
{
    private static readonly TimeSpan RetryDelay = TimeSpan.FromSeconds(5);
    private readonly KafkaOptions _options = options.Value;

    protected override Task ExecuteAsync(CancellationToken stoppingToken) =>
        Task.Run(() => RunAsync(stoppingToken), stoppingToken);

    private async Task RunAsync(CancellationToken ct)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = _options.BootstrapServers,
            GroupId = _options.GroupId,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            // Offsets are committed manually, only after the message is stored in SQL Server.
            EnableAutoCommit = false,
            EnableAutoOffsetStore = false
        };

        using var consumer = new ConsumerBuilder<string, string>(config)
            .SetErrorHandler((_, e) => logger.LogError("Kafka consumer error: {Reason}", e.Reason))
            .SetPartitionsAssignedHandler((_, p) => logger.LogInformation("Assigned partitions: {Partitions}", string.Join(", ", p)))
            .SetPartitionsRevokedHandler((_, p) => logger.LogInformation("Revoked partitions: {Partitions}", string.Join(", ", p.Select(x => x.TopicPartition))))
            .Build();

        consumer.Subscribe(_options.Topic);
        logger.LogInformation("Subscribed to {Topic} as group {GroupId}", _options.Topic, _options.GroupId);

        try
        {
            while (!ct.IsCancellationRequested)
            {
                ConsumeResult<string, string>? result = null;
                try
                {
                    result = consumer.Consume(ct);
                    if (result?.Message is null)
                    {
                        continue;
                    }

                    using (var scope = scopeFactory.CreateScope())
                    {
                        var handler = scope.ServiceProvider.GetRequiredService<IMessageHandler>();
                        await handler.HandleAsync(result.Topic, result.Partition.Value, result.Offset.Value, result.Message.Value, ct);
                    }

                    consumer.Commit(result);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (ConsumeException ex)
                {
                    logger.LogError(ex, "Consume failed: {Reason}", ex.Error.Reason);
                    await Task.Delay(RetryDelay, ct);
                }
                catch (JsonException ex) when (result is not null)
                {
                    // Poison message: retrying cannot help, so log and skip it.
                    logger.LogError(ex, "Skipping undeserializable message at {Offset}", result.TopicPartitionOffset);
                    consumer.Commit(result);
                }
                catch (Exception ex) when (result is not null && !ct.IsCancellationRequested)
                {
                    // Transient failure (e.g. database down): do not commit; rewind so the message is redelivered.
                    logger.LogError(ex, "Processing failed at {Offset}; will retry", result.TopicPartitionOffset);
                    consumer.Seek(result.TopicPartitionOffset);
                    await Task.Delay(RetryDelay, ct);
                }
            }
        }
        catch (OperationCanceledException)
        {
        }
        finally
        {
            // Leaves the group cleanly so partitions are rebalanced immediately.
            consumer.Close();
            logger.LogInformation("Consumer closed");
        }
    }
}
