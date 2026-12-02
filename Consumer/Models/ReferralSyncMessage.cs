namespace Consumer.Models;

/// <summary>
/// Incoming JSON message contract consumed from Kafka.
/// </summary>
public sealed record ReferralSyncMessage(
    int Id,
    string ReferralCode,
    string UserName,
    int InvitedCount,
    decimal BonusBalance,
    string Tier,
    DateTime UpdatedAt);
