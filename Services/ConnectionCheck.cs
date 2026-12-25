using Confluent.Kafka;
using Microsoft.Extensions.Options;
using MongoConsumer.Configuration;
using MongoDB.Driver;
using static MongoConsumer.Constants.Constants;

namespace MongoConsumer.Services;

public class ConnectionCheck
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(ConnectionCheckConfig.TimeoutSeconds);

    private readonly KafkaOptions _kafka;
    private readonly MongoOptions _mongo;
    private readonly ILogger<ConnectionCheck> _logger;

    public ConnectionCheck(IOptions<KafkaOptions> kafka, IOptions<MongoOptions> mongo, ILogger<ConnectionCheck> logger)
    {
        this._kafka = kafka.Value;
        this._mongo = mongo.Value;
        this._logger = logger;
    }

    public async Task<bool> RunAsync()
    {
        bool kafkaOk = CheckKafka();
        bool mongoOk = await CheckMongoAsync();
        return kafkaOk && mongoOk;
    }

    private bool CheckKafka()
    {
        var config = new AdminClientConfig { BootstrapServers = _kafka.BootstrapServers };
        using var admin = new AdminClientBuilder(config)
            .SetLogHandler((_, log) => this._logger.LogDebug(ConnectionMessages.KafkaClientLog, log.Message))
            .Build();

        try
        {
            // no topic name here: asking for a missing topic can make Kafka create it
            var metadata = admin.GetMetadata(Timeout);
            this._logger.LogInformation(ConnectionMessages.KafkaConnected, this._kafka.BootstrapServers, metadata.Brokers.Count);
            return true;
        }
        catch (KafkaException e)
        {
            this._logger.LogError(ConnectionMessages.KafkaFailed, this._kafka.BootstrapServers, e.Error.Reason);
            return false;
        }
    }

    private async Task<bool> CheckMongoAsync()
    {
        try
        {
            var settings = MongoClientSettings.FromConnectionString(this._mongo.ConnectionString);
            settings.ServerSelectionTimeout = Timeout;
            using var client = new MongoClient(settings);

            // MongoDB accepts any database name, so a missing collection means a wrong name
            var collections = await client.GetDatabase(this._mongo.Database).ListCollectionNames().ToListAsync();
            if (!collections.Contains(Collections.TelemetryPackets))
            {
                this._logger.LogError(ConnectionMessages.MongoCollectionMissing, this._mongo.Database, Collections.TelemetryPackets);
                return false;
            }

            this._logger.LogInformation(ConnectionMessages.MongoConnected, this._mongo.Database);
            return true;
        }
        catch (Exception e) when (e is MongoException or TimeoutException)
        {
            // only the error type is logged, the full message may show the connection string
            this._logger.LogError(ConnectionMessages.MongoFailed, this._mongo.Database, e.GetType().Name);
            return false;
        }
    }
}
