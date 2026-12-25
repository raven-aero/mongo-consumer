using MongoDB.Bson.Serialization.Attributes;

namespace MongoConsumer.Models;

public class TelemetryPacket
{
    [BsonId]
    public required string Id { get; set; }

    [BsonElement("droneId")]
    public required string DroneId { get; set; }

    [BsonElement("arrivalUtc")]
    public DateTime ArrivalUtc { get; set; }

    [BsonElement("klvUtc")]
    [BsonIgnoreIfNull]
    public DateTime? KlvUtc { get; set; }

    [BsonElement("telemetry")]
    public Dictionary<string, double> Telemetry { get; set; } = [];

    [BsonElement("other")]
    public Dictionary<string, string> Other { get; set; } = [];
}
