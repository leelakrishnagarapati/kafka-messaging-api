using Confluent.Kafka;
using Publisher.Api.Models;

namespace Publisher.Api.Interfaces;

public interface IMessagePublisher
{
    Task<DeliveryResult<string, string>> PublishAsync(MessageEnvelope message, CancellationToken cancellationToken);
}
