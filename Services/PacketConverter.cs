using System.Text.Json;
using Confluent.Kafka;
using MongoConsumer.Models;
using static MongoConsumer.Constants.Constants;

namespace MongoConsumer.Services;

public static class PacketConverter
{
    public static TelemetryPacket? Convert(ConsumeResult<Ignore, string> message)
    {
        var fields = ReadFields(message.Message.Value);
        if (fields is null || !fields.Remove(PacketFields.DroneId, out string? droneId) || string.IsNullOrWhiteSpace(droneId))
            return null;

        var packet = new TelemetryPacket
        {
            Id = CreateId(message),
            DroneId = droneId,
            ArrivalUtc = message.Message.Timestamp.UtcDateTime
        };

        foreach (var (name, text) in fields)
            AddField(packet, name, text);

        return packet;
    }

    public static RejectedPacket ToRejected(ConsumeResult<Ignore, string> message) => new()
    {
        Id = CreateId(message),
        ArrivalUtc = message.Message.Timestamp.UtcDateTime,
        Content = message.Message.Value
    };

    private static Dictionary<string, string>? ReadFields(string json)
    {
        try
        {
            return JsonSerializer.Deserialize<Dictionary<string, string>>(json);
        }
        catch (JsonException)
        {
            return null;
        }
    }

    // the same Kafka message always gets the same id, so it cannot be stored twice
    private static string CreateId(ConsumeResult<Ignore, string> message) =>
        $"{message.Topic}/{message.Partition.Value}/{message.Offset.Value}/{message.Message.Timestamp.UnixTimestampMs}";

    private static void AddField(TelemetryPacket packet, string name, string text)
    {
        if (name == PacketFields.KlvTime && DateTimeOffset.TryParse(text, out var klvTime))
            packet.KlvUtc = klvTime.UtcDateTime;
        else if (TelemetryFields.Names.TryGetValue(name, out string? ourName) && double.TryParse(text, out double number))
            packet.Telemetry[ourName] = number;
        else
            packet.Other[name] = text;
    }
}
