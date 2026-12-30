using Consumer.Services.Kafka;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;

namespace Consumer.Services.Data;

public sealed class SqlMessageStore(MessagesDbContext db) : IMessageStore
{
    private const int UniqueIndexViolation = 2601;
    private const int UniqueConstraintViolation = 2627;

    public async Task<bool> TryStoreAsync(MessageEnvelope message, string topic, int partition, long offset, CancellationToken cancellationToken)
    {
        // Fast path for the common redelivery case.
        if (await db.Messages.AnyAsync(m => m.MessageId == message.MessageId, cancellationToken))
        {
            return false;
        }

        db.Messages.Add(new StoredMessage
        {
            MessageId = message.MessageId,
            Sender = message.Sender,
            Content = message.Content,
            CreatedAtUtc = message.CreatedAtUtc,
            ReceivedAtUtc = DateTimeOffset.UtcNow,
            Topic = topic,
            Partition = partition,
            Offset = offset
        });

        try
        {
            await db.SaveChangesAsync(cancellationToken);
            return true;
        }
        // The unique index is the real guard against a concurrent duplicate insert.
        catch (DbUpdateException ex) when (ex.InnerException is SqlException { Number: UniqueIndexViolation or UniqueConstraintViolation })
        {
            db.ChangeTracker.Clear();
            return false;
        }
    }
}
