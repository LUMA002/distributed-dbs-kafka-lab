using MongoDB.Bson.Serialization.Attributes;

namespace Consumer.Models;

/// <summary>
/// MongoDB read-model document representing a synchronized referral account.
/// Uses the stable SQL Id as MongoDB _id to guarantee uniqueness at the database level.
/// </summary>
public sealed class ReferralDocument
{
    [BsonId]
    public int Id { get; set; }

    [BsonElement("referralCode")]
    public string ReferralCode { get; set; } = string.Empty;

    [BsonElement("userName")]
    public string UserName { get; set; } = string.Empty;

    [BsonElement("invitedCount")]
    public int InvitedCount { get; set; }

    [BsonElement("bonusBalance")]
    public decimal BonusBalance { get; set; }

    [BsonElement("tier")]
    public string Tier { get; set; } = string.Empty;

    [BsonElement("updatedAt")]
    public DateTime UpdatedAt { get; set; }

    [BsonElement("syncedAtUtc")]
    public DateTime SyncedAtUtc { get; set; }
}
