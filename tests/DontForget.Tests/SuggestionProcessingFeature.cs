using System.Net;
using System.Text.Json;
using Avro;
using Avro.Generic;
using Confluent.Kafka;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;
using Deployagram.ConfluentKafka;
using Deployagram.MockHttp;
using Deployagram.XUnit2;
using RichardSzalay.MockHttp;
using Xunit;
using Xunit.Gherkin.Quick;

namespace DontForget.Tests;

[FeatureFile("./Features/SuggestionProcessing.feature")]
[Collection(DontForgetRunCollection.Name)]
public sealed class SuggestionProcessingFeature : Feature, IDisposable
{
    private static readonly string ExpectedEmailJson = """{"email":"vitest@nodejs.com","subject":"Don't forget to check this out!","body":"We think you've recently considered Refactoring (Fowler, Beck). The 1st edition is available in paperback!"}""";

    private readonly TestRun testRun;
    private readonly MockHttpMessageHandler emailer = new();
    private readonly List<string> bodies = new();
    private MockedRequest? emailerCall;
    private IAsyncDisposable? application;
    private RecordingConsumer? consumerRecorder;

    public SuggestionProcessingFeature(TestRun testRun)
    {
        this.testRun = testRun;
    }

    // Given: DontForget is running, and the Emailer that it calls is mocked to accept the email.
    [Given(@"DontForget is running and the Emailer is mocked")]
    public void GivenDontForgetIsRunningAndTheEmailerIsMocked()
    {
        var logger = testRun.Run.Logger!;
        emailerCall = emailer.When(HttpMethod.Post, DontForgetEnvironment.EmailerBaseUrl + DontForgetEnvironment.EmailPath)
            .With(request =>
            {
                bodies.Add(request.Content!.ReadAsStringAsync().GetAwaiter().GetResult());
                return true;
            })
            .Respond(HttpStatusCode.NoContent);

        // Each record is reported to the Collector before DontForget handles it, and each Emailer call as it is made.
        consumerRecorder = new RecordingConsumer(logger, DontForgetEnvironment.CallerName);
        var emailerRecorder = new MockHttpRecorder(logger, DontForgetEnvironment.CallerName, DontForgetEnvironment.EmailerName, DontForgetEnvironment.EmailerBaseUrl, emailer);

        application = DontForgetApplication.StartAsync(new DontForgetOptions
        {
            KafkaBrokers = testRun.Run.Kafka.BootstrapServers,
            SchemaRegistryUrl = testRun.Run.Kafka.SchemaRegistryUrl,
            EmailerBaseUrl = new Uri(DontForgetEnvironment.EmailerBaseUrl),
            Http = new HttpClient(emailerRecorder),
            BeforeEachMessage = result => consumerRecorder.RecordAsync(result),
        }).GetAwaiter().GetResult();
    }

    // When: a suggestion arrives on the topic, as Avro, written with the registered schema.
    [When(@"a suggestion arrives on the topic")]
    public void WhenASuggestionArrivesOnTheTopic()
    {
        var kafka = testRun.Run.Kafka;
        var registry = new CachedSchemaRegistryClient(new SchemaRegistryConfig { Url = kafka.SchemaRegistryUrl });
        var schema = (RecordSchema)Avro.Schema.Parse(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "schemas", "dont_forget_message.avsc")));
        var suggestion = new GenericRecord((RecordSchema)schema.Fields.Single(f => f.Name == "suggestion").Schema);
        suggestion.Add("name", "Refactoring");
        suggestion.Add("edition", "1st");
        suggestion.Add("format", "paperback");
        suggestion.Add("authors", new object[] { "Fowler Martin", "Beck Kent" });
        var value = new GenericRecord(schema);
        value.Add("email", DontForgetEnvironment.Email);
        value.Add("suggestion", suggestion);

        using var producer = new ProducerBuilder<string, GenericRecord>(new ProducerConfig { BootstrapServers = kafka.BootstrapServers })
            .SetValueSerializer(new AvroSerializer<GenericRecord>(registry))
            .Build();
        producer.ProduceAsync(DontForgetEnvironment.Topic, new Message<string, GenericRecord> { Key = DontForgetEnvironment.Email, Value = value }).GetAwaiter().GetResult();
    }

    // Then: the Emailer is called once, with the email as JSON.
    [Then(@"the Emailer is called once with the suggestion email as JSON")]
    public void ThenTheEmailerIsCalledOnceWithTheSuggestionEmailAsJson()
    {
        var deadline = DateTime.UtcNow.AddSeconds(15);
        while (emailer.GetMatchCount(emailerCall!) < 1 && DateTime.UtcNow < deadline)
        {
            Task.Delay(100).GetAwaiter().GetResult();
        }
        Assert.Equal(1, emailer.GetMatchCount(emailerCall!));
        Assert.Single(bodies);
        var expected = JsonSerializer.Deserialize<Dictionary<string, string>>(ExpectedEmailJson);
        var actual = JsonSerializer.Deserialize<Dictionary<string, string>>(bodies[0]);
        Assert.Equal(expected!.Count, actual!.Count);
        foreach (var pair in expected)
        {
            Assert.Equal(pair.Value, actual[pair.Key]);
        }
    }

    // Stops DontForget when the scenario has run, so that its last records are recorded, then marks the scenario's end on the Collector.
    // xUnit v2 creates a new feature instance for each scenario, and disposes it after.
    public void Dispose()
    {
        if (application != null)
        {
            application.DisposeAsync().AsTask().GetAwaiter().GetResult();
        }
        DeployagramTestMarks.MarkEndAsync("SuggestionProcessingFeature.A suggestion arrives on the topic, and the Emailer is called with the email").GetAwaiter().GetResult();
    }
}
