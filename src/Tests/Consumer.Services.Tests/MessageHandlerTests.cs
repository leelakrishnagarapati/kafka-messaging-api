using System.Text.Json;
using Consumer.Services.Data;
using Consumer.Services.Kafka;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;

namespace Consumer.Services.Tests;

public class MessageHandlerTests
{
    private readonly IMessageStore _store = Substitute.For<IMessageStore>();
    private readonly MessageHandler _handler;

    public MessageHandlerTests()
    {
        _handler = new MessageHandler(_store, NullLogger<MessageHandler>.Instance);
    }

    [Fact]
    public async Task HandleAsync_ValidPayload_StoresMessageWithKafkaCoordinates()
    {
        var envelope = new MessageEnvelope(Guid.NewGuid(), "alice", "hello", DateTimeOffset.UtcNow);
        _store.TryStoreAsync(Arg.Any<MessageEnvelope>(), Arg.Any<string>(), Arg.Any<int>(), Arg.Any<long>(), Arg.Any<CancellationToken>())
            .Returns(true);

        await _handler.HandleAsync("messages", 1, 42, JsonSerializer.Serialize(envelope), CancellationToken.None);

        await _store.Received(1).TryStoreAsync(
            Arg.Is<MessageEnvelope>(m => m.MessageId == envelope.MessageId && m.Sender == "alice" && m.Content == "hello"),
            "messages", 1, 42, Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task HandleAsync_DuplicateMessage_DoesNotThrow()
    {
        var envelope = new MessageEnvelope(Guid.NewGuid(), "alice", "hello", DateTimeOffset.UtcNow);
        _store.TryStoreAsync(default!, default!, default, default, default).ReturnsForAnyArgs(false);

        var exception = await Record.ExceptionAsync(() =>
            _handler.HandleAsync("messages", 0, 1, JsonSerializer.Serialize(envelope), CancellationToken.None));

        Assert.Null(exception);
    }

    [Theory]
    [InlineData("not json")]
    [InlineData("null")]
    public async Task HandleAsync_InvalidPayload_ThrowsJsonExceptionAndDoesNotStore(string payload)
    {
        await Assert.ThrowsAnyAsync<JsonException>(() => _handler.HandleAsync("messages", 0, 1, payload, CancellationToken.None));

        await _store.DidNotReceiveWithAnyArgs().TryStoreAsync(default!, default!, default, default, default);
    }

    [Fact]
    public async Task HandleAsync_StoreFails_PropagatesExceptionSoOffsetIsNotCommitted()
    {
        var envelope = new MessageEnvelope(Guid.NewGuid(), "alice", "hello", DateTimeOffset.UtcNow);
        _store.TryStoreAsync(default!, default!, default, default, default)
            .ReturnsForAnyArgs<Task<bool>>(_ => throw new InvalidOperationException("db down"));

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            _handler.HandleAsync("messages", 0, 1, JsonSerializer.Serialize(envelope), CancellationToken.None));
    }
}
