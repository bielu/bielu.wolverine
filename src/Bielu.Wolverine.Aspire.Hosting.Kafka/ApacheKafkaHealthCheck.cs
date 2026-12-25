using Confluent.Kafka.Admin;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace Bielu.Wolverine.Aspire.Hosting.Kafka;

/// <summary>
/// Healthy once the broker answers a topic listing. Aspire's proxy accepts connections before the broker
/// is up, so an open port proves nothing.
/// </summary>
internal sealed class ApacheKafkaHealthCheck(Func<string?> connectionString) : IHealthCheck
{
    public async Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        var bootstrapServers = connectionString();
        if (string.IsNullOrEmpty(bootstrapServers))
        {
            return HealthCheckResult.Unhealthy("The Kafka endpoint is not allocated yet");
        }

        try
        {
            await using var admin = AsyncAdmin.Create(new Dictionary<string, object?>
            {
                ["bootstrap.servers"] = bootstrapServers,
                ["request.timeout.ms"] = 3000,
                ["default.api.timeout.ms"] = 3000
            });

            await admin.ListTopics().Names().Get().WaitAsync(TimeSpan.FromSeconds(5), cancellationToken)
                .ConfigureAwait(false);
            return HealthCheckResult.Healthy();
        }
        catch (Exception e)
        {
            return HealthCheckResult.Unhealthy("Kafka did not answer a topic listing", e);
        }
    }
}
