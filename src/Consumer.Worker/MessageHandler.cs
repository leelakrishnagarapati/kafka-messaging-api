using System.Text.Json;
using Consumer.Worker.Data;
using Consumer.Worker.Kafka;

namespace Consumer.Worker;

public interface IMessageHandler
{
    /// <exception cref="JsonException">The payload is not a valid message (poison message).</exception>
    Task HandleAsync(string topic, int partition, long offset, string payload, CancellationToken cancellationToken);
}

public sealed class MessageHandler(IMessageStore store, ILogger<MessageHandler> logger) : IMessageHandler
{
    public async Task HandleAsync(string topic, int partition, long offset, string payload, CancellationToken cancellationToken)
    {
        var message = JsonSerializer.Deserialize<MessageEnvelope>(payload)
            ?? throw new JsonException("Message body was null.");

        if (await store.TryStoreAsync(message, topic, partition, offset, cancellationToken))
        {
            logger.LogInformation("Stored message {MessageId} from {Topic}[{Partition}]@{Offset}", message.MessageId, topic, partition, offset);
        }
        else
        {
            logger.LogWarning("Duplicate message {MessageId} ignored", message.MessageId);
        }
    }
}
