using Confluent.Kafka;
using Microsoft.Extensions.Options;
using MongoConsumer.Configuration;
using MongoConsumer.Models;
using MongoDB.Driver;
using static MongoConsumer.Constants.Constants;

namespace MongoConsumer.Services;

public class PacketConsumer : BackgroundService
{
    private readonly KafkaOptions _kafka;
    private readonly PacketStore _store;
    private readonly ILogger<PacketConsumer> _logger;

    public PacketConsumer(IOptions<KafkaOptions> kafka, PacketStore store, ILogger<PacketConsumer> logger)
    {
        this._kafka = kafka.Value;
        this._store = store;
        this._logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var consumer = CreateConsumer();
        consumer.Subscribe(this._kafka.Topic);
        this._logger.LogInformation(ConsumerMessages.Started, this._kafka.Topic, this._kafka.GroupId);

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                var batch = ReadBatch(consumer);
                if (batch.Count == 0)
                    continue;

                // commit only after the save, so a crash can never lose a packet
                await SaveBatchAsync(batch, stoppingToken);
                Commit(consumer);
            }
        }
        catch (OperationCanceledException)
        {
            // the service is stopping, a batch that was not committed is read again next time
        }
        finally
        {
            consumer.Close();
            this._logger.LogInformation(ConsumerMessages.Stopped);
        }
    }

    private IConsumer<Ignore, string> CreateConsumer()
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = this._kafka.BootstrapServers,
            GroupId = this._kafka.GroupId,
            EnableAutoCommit = false,
            // no saved position yet: start from the first packet
            AutoOffsetReset = AutoOffsetReset.Earliest
        };
        return new ConsumerBuilder<Ignore, string>(config).Build();
    }

    // returns when the batch is full or the time is over
    private List<ConsumeResult<Ignore, string>> ReadBatch(IConsumer<Ignore, string> consumer)
    {
        var batch = new List<ConsumeResult<Ignore, string>>();
        var deadline = DateTime.UtcNow.AddMilliseconds(BatchConfig.MaxWaitMs);

        try
        {
            while (batch.Count < BatchConfig.MaxPackets && DateTime.UtcNow < deadline)
            {
                var message = consumer.Consume(BatchConfig.PollMs);
                if (message is not null)
                    batch.Add(message);
            }
        }
        catch (ConsumeException e)
        {
            // packets read before the error are still returned
            this._logger.LogError(ConsumerMessages.ReadFailed, e.Error.Reason);
        }

        return batch;
    }

    private async Task SaveBatchAsync(List<ConsumeResult<Ignore, string>> batch, CancellationToken stoppingToken)
    {
        var packets = new List<TelemetryPacket>();
        var rejected = new List<RejectedPacket>();

        foreach (var message in batch)
        {
            var packet = PacketConverter.Convert(message);
            if (packet is not null)
                packets.Add(packet);
            else
                rejected.Add(PacketConverter.ToRejected(message));
        }

        while (!await TrySaveAsync(packets, rejected, stoppingToken))
            await Task.Delay(TimeSpan.FromSeconds(BatchConfig.RetryDelaySeconds), stoppingToken);

        this._logger.LogDebug(ConsumerMessages.BatchSaved, packets.Count);
        if (rejected.Count > 0)
            this._logger.LogWarning(ConsumerMessages.PacketsRejected, rejected.Count);
    }

    private async Task<bool> TrySaveAsync(List<TelemetryPacket> packets, List<RejectedPacket> rejected, CancellationToken stoppingToken)
    {
        try
        {
            await this._store.SaveAsync(packets, rejected, stoppingToken);
            return true;
        }
        catch (Exception e) when (e is MongoException or TimeoutException)
        {
            this._logger.LogError(ConsumerMessages.SaveFailed, e.GetType().Name, BatchConfig.RetryDelaySeconds);
            return false;
        }
    }

    private void Commit(IConsumer<Ignore, string> consumer)
    {
        try
        {
            consumer.Commit();
        }
        catch (KafkaException e)
        {
            // safe to continue: the packets are saved, at worst they are read again
            this._logger.LogError(ConsumerMessages.CommitFailed, e.Error.Reason);
        }
    }
}
