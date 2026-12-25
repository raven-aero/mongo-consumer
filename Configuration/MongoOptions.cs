namespace MongoConsumer.Configuration;

public class MongoOptions
{
    public const string SectionName = "Mongo";

    public string ConnectionString { get; set; } = "";
    public string Database { get; set; } = "";

    public bool IsComplete() =>
        !string.IsNullOrWhiteSpace(ConnectionString)
        && !string.IsNullOrWhiteSpace(Database);
}
