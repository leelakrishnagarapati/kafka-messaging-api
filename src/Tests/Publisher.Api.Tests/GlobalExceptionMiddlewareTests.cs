using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging.Abstractions;
using Publisher.Api.Middleware;

namespace Publisher.Api.Tests;

public class GlobalExceptionMiddlewareTests
{
    [Fact]
    public async Task Invoke_NoException_PassesThrough()
    {
        var context = new DefaultHttpContext();
        var middleware = new GlobalExceptionMiddleware(_ => { context.Response.StatusCode = 202; return Task.CompletedTask; },
            NullLogger<GlobalExceptionMiddleware>.Instance);

        await middleware.InvokeAsync(context);

        Assert.Equal(202, context.Response.StatusCode);
    }

    [Fact]
    public async Task Invoke_UnhandledException_Returns500ProblemJson()
    {
        var context = new DefaultHttpContext();
        context.Response.Body = new MemoryStream();
        var middleware = new GlobalExceptionMiddleware(_ => throw new InvalidOperationException("boom"),
            NullLogger<GlobalExceptionMiddleware>.Instance);

        await middleware.InvokeAsync(context);

        Assert.Equal(StatusCodes.Status500InternalServerError, context.Response.StatusCode);
        context.Response.Body.Position = 0;
        var body = await new StreamReader(context.Response.Body).ReadToEndAsync();
        Assert.Contains("An unexpected error occurred.", body);
        Assert.DoesNotContain("boom", body);
    }

    [Fact]
    public async Task Invoke_ClientAborted_Returns499WithoutBody()
    {
        using var cts = new CancellationTokenSource();
        var context = new DefaultHttpContext { RequestAborted = cts.Token };
        cts.Cancel();
        var middleware = new GlobalExceptionMiddleware(_ => throw new OperationCanceledException(),
            NullLogger<GlobalExceptionMiddleware>.Instance);

        await middleware.InvokeAsync(context);

        Assert.Equal(499, context.Response.StatusCode);
    }
}
