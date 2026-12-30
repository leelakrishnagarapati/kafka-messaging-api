using Consumer.Services.Data;
using Consumer.Services.Kafka;
using Microsoft.EntityFrameworkCore;

namespace Consumer.Services.Tests;

public class SqlMessageStoreTests : IDisposable
{
    private readonly MessagesDbContext _db;
    private readonly SqlMessageStore _store;

    public SqlMessageStoreTests()
    {
        var options = new DbContextOptionsBuilder<MessagesDbContext>()
            .UseInMemoryDatabase(Guid.NewGuid().ToString())
            .Options;
        _db = new MessagesDbContext(options);
        _store = new SqlMessageStore(_db);
    }

    public void Dispose() => _db.Dispose();

    [Fact]
    public async Task TryStoreAsync_NewMessage_PersistsAllFieldsAndReturnsTrue()
    {
        var created = DateTimeOffset.UtcNow.AddMinutes(-1);
        var message = new MessageEnvelope(Guid.NewGuid(), "alice", "hello", created);

        var stored = await _store.TryStoreAsync(message, "messages", 2, 15, CancellationToken.None);

        Assert.True(stored);
        var row = await _db.Messages.SingleAsync();
        Assert.Equal(message.MessageId, row.MessageId);
        Assert.Equal("alice", row.Sender);
        Assert.Equal("hello", row.Content);
        Assert.Equal(created, row.CreatedAtUtc);
        Assert.Equal("messages", row.Topic);
        Assert.Equal(2, row.Partition);
        Assert.Equal(15, row.Offset);
        Assert.True(row.ReceivedAtUtc >= created);
    }

    [Fact]
    public async Task TryStoreAsync_SameMessageIdTwice_StoresOnceAndReturnsFalse()
    {
        var message = new MessageEnvelope(Guid.NewGuid(), "alice", "hello", DateTimeOffset.UtcNow);

        var first = await _store.TryStoreAsync(message, "messages", 0, 1, CancellationToken.None);
        var second = await _store.TryStoreAsync(message, "messages", 0, 1, CancellationToken.None);

        Assert.True(first);
        Assert.False(second);
        Assert.Equal(1, await _db.Messages.CountAsync());
    }

    [Fact]
    public async Task TryStoreAsync_DifferentMessageIds_StoresBoth()
    {
        await _store.TryStoreAsync(new MessageEnvelope(Guid.NewGuid(), "alice", "one", DateTimeOffset.UtcNow), "messages", 0, 1, CancellationToken.None);
        await _store.TryStoreAsync(new MessageEnvelope(Guid.NewGuid(), "alice", "two", DateTimeOffset.UtcNow), "messages", 0, 2, CancellationToken.None);

        Assert.Equal(2, await _db.Messages.CountAsync());
    }
}
