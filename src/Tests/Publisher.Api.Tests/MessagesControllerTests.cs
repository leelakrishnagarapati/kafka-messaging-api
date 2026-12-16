using Confluent.Kafka;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using Publisher.Api.Controllers;
using Publisher.Api.Interfaces;
using Publisher.Api.Models;

namespace Publisher.Api.Tests;

public class MessagesControllerTests
{
    private readonly IMessagePublisher _publisher = Substitute.For<IMessagePublisher>();
    private readonly MessagesController _controller;

    public MessagesControllerTests()
    {
        _controller = new MessagesController(_publisher, NullLogger<MessagesController>.Instance);
    }

    [Fact]
    public async Task Publish_ValidRequest_ReturnsAccepted()
    {
        _publisher.PublishAsync(Arg.Any<MessageEnvelope>(), Arg.Any<CancellationToken>())
            .Returns(new DeliveryResult<string, string>
            {
                Topic = "messages",
                Partition = new Partition(2),
                Offset = new Offset(7)
            });

        var result = await _controller.Publish(new SendMessageRequest { Sender = "alice", Content = "hello" }, CancellationToken.None);

        Assert.IsType<AcceptedResult>(result);
    }

    [Fact]
    public async Task Publish_TrimsSender_AndPublishesEnvelope()
    {
        _publisher.PublishAsync(Arg.Any<MessageEnvelope>(), Arg.Any<CancellationToken>())
            .Returns(new DeliveryResult<string, string>());

        await _controller.Publish(new SendMessageRequest { Sender = "  alice  ", Content = "hello" }, CancellationToken.None);

        await _publisher.Received(1).PublishAsync(
            Arg.Is<MessageEnvelope>(m => m.Sender == "alice" && m.Content == "hello" && m.MessageId != Guid.Empty),
            Arg.Any<CancellationToken>());
    }

    [Theory]
    [InlineData("   ", "hello")]
    [InlineData("alice", "   ")]
    [InlineData(null, "hello")]
    [InlineData("alice", null)]
    public async Task Publish_BlankSenderOrContent_ReturnsBadRequestAndDoesNotPublish(string? sender, string? content)
    {
        var result = await _controller.Publish(new SendMessageRequest { Sender = sender, Content = content }, CancellationToken.None);

        Assert.IsType<BadRequestObjectResult>(result);
        await _publisher.DidNotReceiveWithAnyArgs().PublishAsync(default!, default);
    }

    [Fact]
    public async Task Publish_KafkaFails_Returns503()
    {
        _publisher.PublishAsync(Arg.Any<MessageEnvelope>(), Arg.Any<CancellationToken>())
            .Returns<DeliveryResult<string, string>>(_ => throw new ProduceException<string, string>(
                new Error(ErrorCode.Local_MsgTimedOut), new DeliveryResult<string, string>()));

        var result = await _controller.Publish(new SendMessageRequest { Sender = "alice", Content = "hello" }, CancellationToken.None);

        var problem = Assert.IsAssignableFrom<ObjectResult>(result);
        Assert.Equal(StatusCodes.Status503ServiceUnavailable, problem.StatusCode);
    }
}
