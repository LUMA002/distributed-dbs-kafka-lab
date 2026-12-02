namespace Producer.Models;

/// <summary>
/// Configuration settings for the Kafka referral producer worker.
/// </summary>
public sealed class ProducerOptions
{
    public string BootstrapServers { get; set; } = string.Empty;
    public string Topic { get; set; } = string.Empty;
    public int PollIntervalSeconds { get; set; } = 2;
    public int BatchSize { get; set; } = 50;
    public bool ReplayOnStartup { get; set; }
}
