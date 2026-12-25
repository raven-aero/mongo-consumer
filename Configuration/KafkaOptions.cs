namespace MongoConsumer.Configuration;

public class KafkaOptions
{
    public const string SectionName = "Kafka";

    public string BootstrapServers { get; set; } = "";
    public string Topic { get; set; } = "";
    public string GroupId { get; set; } = "";

    public bool IsComplete() =>
        !string.IsNullOrWhiteSpace(BootstrapServers)
        && !string.IsNullOrWhiteSpace(Topic)
        && !string.IsNullOrWhiteSpace(GroupId);
}
