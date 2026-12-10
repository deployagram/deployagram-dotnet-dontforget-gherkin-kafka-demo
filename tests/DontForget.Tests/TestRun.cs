using Xunit;

namespace DontForget.Tests;

/// <summary>Starts Deployagram, then Kafka and the Schema Registry, once for the test run, and stops them at the end.</summary>
public sealed class TestRun : IAsyncLifetime
{
    public DontForgetRunFixture Run { get; } = new DontForgetRunFixture();

    public Task InitializeAsync() => Run.InitializeAsync();

    public Task DisposeAsync() => Run.DisposeAsync();
}
