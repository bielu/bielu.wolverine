using Aspire.Hosting;
using Aspire.Hosting.Testing;
using JasperFx.Core;
using Microsoft.Extensions.Hosting;
using Wolverine;

namespace Bielu.Wolverine.Kafka.Confluent.Tests;

/// <summary>
/// Starts the test AppHost (one Kafka broker) once for every integration test.
/// </summary>
public sealed class KafkaFixture : IAsyncLifetime
{
    private static readonly TimeSpan _startupTimeout = TimeSpan.FromMinutes(3);

    private DistributedApplication? _app;

    public string BootstrapServers { get; private set; } = string.Empty;

    public async Task InitializeAsync()
    {
        using var cancellation = new CancellationTokenSource(_startupTimeout);
        var token = cancellation.Token;

        var appHost = await DistributedApplicationTestingBuilder
            .CreateAsync<Projects.Bielu_Wolverine_Kafka_Confluent_Tests_AppHost>(token);

        _app = await appHost.BuildAsync(token);
        await _app.StartAsync(token);
        await _app.ResourceNotifications.WaitForResourceHealthyAsync("kafka", token);

        BootstrapServers = await _app.GetConnectionStringAsync("kafka", token)
                           ?? throw new InvalidOperationException("The kafka resource has no connection string");
    }

    /// <summary>
    /// A Wolverine host on this broker, in a consumer group of its own unless one is given, reading each
    /// topic from the start so a test never misses what it sent before the group joined.
    /// </summary>
    public async Task<IHost> StartHostAsync(Action<WolverineOptions> configure, string? groupId = null)
    {
        var host = await Host.CreateDefaultBuilder()
            .UseWolverine(opts =>
            {
                opts.Discovery.DisableConventionalDiscovery();
                opts.UseConfluentKafka(BootstrapServers)
                    .AutoProvision()
                    .ConfigureConsumers(config =>
                    {
                        config[ConfluentKafkaConfigKeys.GroupId] = groupId ?? $"tests-{Guid.NewGuid():N}";
                        config[ConfluentKafkaConfigKeys.AutoOffsetReset] = "earliest";
                    });

                configure(opts);
            })
            .StartAsync();

        return host;
    }

    public static string UniqueTopic(string prefix) => $"{prefix}-{Guid.NewGuid().ToString("N")[..12]}";

    public async Task DisposeAsync()
    {
        if (_app != null)
        {
            await _app.DisposeAsync();
        }
    }
}

[CollectionDefinition(Name)]
public sealed class KafkaCollection : ICollectionFixture<KafkaFixture>
{
    public const string Name = "kafka";
}
