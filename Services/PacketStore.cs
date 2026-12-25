using Microsoft.Extensions.Options;
using MongoConsumer.Configuration;
using MongoConsumer.Models;
using MongoDB.Driver;
using static MongoConsumer.Constants.Constants;

namespace MongoConsumer.Services;

public class PacketStore
{
    private readonly IMongoCollection<TelemetryPacket> _packets;
    private readonly IMongoCollection<RejectedPacket> _rejected;

    public PacketStore(IOptions<MongoOptions> options)
    {
        var client = new MongoClient(options.Value.ConnectionString);
        var database = client.GetDatabase(options.Value.Database);
        this._packets = database.GetCollection<TelemetryPacket>(Collections.TelemetryPackets);
        this._rejected = database.GetCollection<RejectedPacket>(Collections.RejectedPackets);
    }

    public async Task SaveAsync(List<TelemetryPacket> packets, List<RejectedPacket> rejected, CancellationToken stoppingToken)
    {
        await InsertAsync(this._packets, packets, stoppingToken);
        await InsertAsync(this._rejected, rejected, stoppingToken);
    }

    private static async Task InsertAsync<T>(IMongoCollection<T> collection, List<T> documents, CancellationToken stoppingToken)
    {
        if (documents.Count == 0)
            return;

        try
        {
            // not ordered: one duplicate does not stop the rest of the batch
            await collection.InsertManyAsync(documents, new InsertManyOptions { IsOrdered = false }, stoppingToken);
        }
        catch (MongoBulkWriteException<T> e) when (OnlyDuplicates(e))
        {
            // already saved before a restart, nothing to do
        }
    }

    private static bool OnlyDuplicates<T>(MongoBulkWriteException<T> e) =>
        e.WriteConcernError is null
        && e.WriteErrors.All(error => error.Category == ServerErrorCategory.DuplicateKey);
}
