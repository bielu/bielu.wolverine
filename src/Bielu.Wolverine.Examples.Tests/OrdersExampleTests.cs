using System.Net;
using System.Net.Http.Json;
using Aspire.Hosting;
using Aspire.Hosting.Testing;

namespace Bielu.Wolverine.Examples.Tests;

public sealed class OrdersExampleTests
{
    private static readonly TimeSpan _startupTimeout = TimeSpan.FromMinutes(3);
    private static readonly TimeSpan _deliveryTimeout = TimeSpan.FromSeconds(60);

    [Fact]
    public async Task PlacedOrder_ShouldBeShippedThroughKafka()
    {
        using var cancellation = new CancellationTokenSource(_startupTimeout);
        var token = cancellation.Token;

        var appHost = await DistributedApplicationTestingBuilder
            .CreateAsync<Projects.Bielu_Wolverine_Examples_AppHost>(token);
        await using var app = await appHost.BuildAsync(token);
        await app.StartAsync(token);
        await app.ResourceNotifications.WaitForResourceHealthyAsync("orders", token);

        using var client = app.CreateHttpClient("orders");
        using var placed = await client.PostAsJsonAsync("/orders", new { Customer = "customer-1", Total = 42.5m },
            token);
        placed.StatusCode.ShouldBe(HttpStatusCode.Accepted);
        var order = await placed.Content.ReadFromJsonAsync<OrderResponse>(token);

        // The order travels orders.placed -> handler -> orders.shipped -> handler before it is visible
        var deadline = DateTimeOffset.UtcNow + _deliveryTimeout;
        HttpStatusCode status;
        do
        {
            await Task.Delay(500, token);
            using var shipped = await client.GetAsync($"/orders/{order!.OrderId}", token);
            status = shipped.StatusCode;
        } while (status == HttpStatusCode.NotFound && DateTimeOffset.UtcNow < deadline);

        status.ShouldBe(HttpStatusCode.OK);
    }

    private sealed record OrderResponse(Guid OrderId);
}
