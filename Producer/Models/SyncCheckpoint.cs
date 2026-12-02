namespace Producer.Models;

/// <summary>
/// Persisted composite watermark tracking the last synchronized SQL record.
/// </summary>
public sealed class SyncCheckpoint
{
    public string StreamName { get; set; } = string.Empty;
    public DateTime LastProcessedAt { get; set; }
    public int LastProcessedId { get; set; }
}
