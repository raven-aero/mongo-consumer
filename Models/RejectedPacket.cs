using MongoDB.Bson.Serialization.Attributes;

namespace MongoConsumer.Models;

public class RejectedPacket
{
    [BsonId]
    public required string Id { get; set; }

    [BsonElement("arrivalUtc")]
    public DateTime ArrivalUtc { get; set; }

    [BsonElement("content")]
    public required string Content { get; set; }
}
