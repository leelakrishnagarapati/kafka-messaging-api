using System.ComponentModel.DataAnnotations;

namespace Publisher.Api.Models;

public sealed class SendMessageRequest
{
    [Required, StringLength(100, MinimumLength = 1)]
    public string? Sender { get; init; }

    [Required, StringLength(4000, MinimumLength = 1)]
    public string? Content { get; init; }
}
