namespace Producer.Models;

/// <summary>
/// Authoritative referral account record stored in PostgreSQL.
/// </summary>
public sealed class ReferralAccount
{
    public int Id { get; set; }
    public string ReferralCode { get; set; } = string.Empty;
    public string UserName { get; set; } = string.Empty;
    public int InvitedCount { get; set; }
    public decimal BonusBalance { get; set; }
    public string Tier { get; set; } = "Novice";
    public DateTime UpdatedAt { get; set; }
}
