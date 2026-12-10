using Xunit;

namespace DontForget.Tests;

/// <summary>Shares one TestRun, and so one set of Kafka containers, between the features of the test project.</summary>
[CollectionDefinition(DontForgetRunCollection.Name)]
public sealed class DontForgetRunCollection : ICollectionFixture<TestRun>
{
    public const string Name = "DontForget run";
}
