namespace Consumer.Models;

/// <summary>
/// Configuration settings for the Kafka-to-MongoDB referral consumer worker.
/// </summary>
public sealed class ConsumerOptions
{
    public string BootstrapServers { get; set; } = string.Empty;
    public string Topic { get; set; } = string.Empty;
    public string GroupId { get; set; } = string.Empty;
    public string MongoConnectionString { get; set; } = string.Empty;
    public string MongoDatabase { get; set; } = string.Empty;
    public string MongoCollection { get; set; } = string.Empty;
}
