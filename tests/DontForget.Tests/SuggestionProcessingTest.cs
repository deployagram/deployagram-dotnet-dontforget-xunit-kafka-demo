using System.Net;
using System.Text.Json;
using Avro;
using Avro.Generic;
using Confluent.Kafka;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;
using Deployagram.ConfluentKafka;
using Deployagram.LoggerClient;
using Deployagram.MockHttp;
using RichardSzalay.MockHttp;
using Xunit;

namespace DontForget.Tests;

public sealed class SuggestionProcessingTest(DontForgetRunFixture run)
{
    private static readonly string ExpectedEmailJson = """{"email":"vitest@nodejs.com","subject":"Don't forget to check this out!","body":"We think you've recently considered Refactoring (Fowler, Beck). The 1st edition is available in paperback!"}""";

    [Fact]
    public async Task MessageIsProcessed()
    {
        var kafka = run.Kafka;
        var logger = run.Logger!;
        var emailer = new MockHttpMessageHandler();
        var bodies = new List<string>();
        var emailerCall = emailer.When(HttpMethod.Post, DontForgetEnvironment.EmailerBaseUrl + DontForgetEnvironment.EmailPath)
            .With(request =>
            {
                bodies.Add(request.Content!.ReadAsStringAsync().GetAwaiter().GetResult());
                return true;
            })
            .Respond(HttpStatusCode.NoContent);

        // Each record is reported to the Collector before DontForget handles it, and each Emailer call as it is made.
        var consumerRecorder = new RecordingConsumer(logger, DontForgetEnvironment.CallerName);
        var emailerRecorder = new MockHttpRecorder(logger, DontForgetEnvironment.CallerName, DontForgetEnvironment.EmailerName, DontForgetEnvironment.EmailerBaseUrl, emailer);

        await using var application = await DontForgetApplication.StartAsync(new DontForgetOptions
        {
            KafkaBrokers = kafka.BootstrapServers,
            SchemaRegistryUrl = kafka.SchemaRegistryUrl,
            EmailerBaseUrl = new Uri(DontForgetEnvironment.EmailerBaseUrl),
            Http = new HttpClient(emailerRecorder),
            BeforeEachMessage = result => consumerRecorder.RecordAsync(result),
        });

        await WhenMessageArrivesOnKafka(kafka);

        await ThenEmailerIsCalled(emailer, emailerCall, bodies);
    }

    // When: a suggestion arrives on the topic, as Avro, written with the registered schema.
    private static async Task WhenMessageArrivesOnKafka(KafkaFixture kafka)
    {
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
        await producer.ProduceAsync(DontForgetEnvironment.Topic, new Message<string, GenericRecord> { Key = DontForgetEnvironment.Email, Value = value });
    }

    // Then: the Emailer is called once, with the email as JSON.
    private static async Task ThenEmailerIsCalled(MockHttpMessageHandler emailer, MockedRequest emailerCall, List<string> bodies)
    {
        var deadline = DateTime.UtcNow.AddSeconds(15);
        while (emailer.GetMatchCount(emailerCall) < 1 && DateTime.UtcNow < deadline)
        {
            await Task.Delay(100);
        }
        Assert.Equal(1, emailer.GetMatchCount(emailerCall));
        Assert.Single(bodies);
        var expected = JsonSerializer.Deserialize<Dictionary<string, string>>(ExpectedEmailJson);
        var actual = JsonSerializer.Deserialize<Dictionary<string, string>>(bodies[0]);
        Assert.Equal(expected, actual);
    }
}
