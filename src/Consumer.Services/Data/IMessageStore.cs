using Consumer.Services.Kafka;

namespace Consumer.Services.Data;

public interface IMessageStore
{
    /// <returns>True if the message was stored; false if it was already stored (duplicate).</returns>
    Task<bool> TryStoreAsync(MessageEnvelope message, string topic, int partition, long offset, CancellationToken cancellationToken);
}
