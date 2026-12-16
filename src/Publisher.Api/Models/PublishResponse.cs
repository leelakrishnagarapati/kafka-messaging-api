namespace Publisher.Api.Models;

public sealed record PublishResponse(Guid MessageId, string Topic, int Partition, long Offset);
