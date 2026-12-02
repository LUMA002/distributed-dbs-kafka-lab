namespace Producer.Models;

/// <summary>
/// JSON message payload published to Kafka for each new or updated referral account.
/// </summary>
public sealed record ReferralSyncMessage(
    int Id,
    string ReferralCode,
    string UserName,
    int InvitedCount,
    decimal BonusBalance,
    string Tier,
    DateTime UpdatedAt);
