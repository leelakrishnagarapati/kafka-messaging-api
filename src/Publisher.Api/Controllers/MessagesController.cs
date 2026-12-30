using Confluent.Kafka;
using Microsoft.AspNetCore.Mvc;
using Publisher.Api.Interfaces;
using Publisher.Api.Models;

namespace Publisher.Api.Controllers;

[ApiController]
[Route("api/[controller]")]
public sealed class MessagesController(IMessagePublisher publisher, ILogger<MessagesController> logger) : ControllerBase
{
    /// <summary>Publishes a message to the Kafka topic.</summary>
    [HttpPost]
    // [ProducesResponseType(typeof(PublishResponse), StatusCodes.Status202Accepted)]
    public async Task<IActionResult> Publish([FromBody] SendMessageRequest request, CancellationToken ct)
    {
        // [ApiController] has already rejected invalid models with a 400; this catches whitespace-only values.
        if (string.IsNullOrWhiteSpace(request.Sender) || string.IsNullOrWhiteSpace(request.Content))
        {
            return BadRequest(new { error = "Sender and Content must not be blank." });
        }

        var message = new MessageEnvelope(Guid.NewGuid(), request.Sender.Trim(), request.Content, DateTimeOffset.UtcNow);

        try
        {
            var result = await publisher.PublishAsync(message, ct);
            return Accepted();
        }
        catch (ProduceException<string, string> ex)
        {
            logger.LogError(ex, "Kafka rejected message {MessageId}: {Reason}", message.MessageId, ex.Error.Reason);
            return Problem("Message broker is unavailable or rejected the message.", statusCode: StatusCodes.Status503ServiceUnavailable);
        }
    }
}
