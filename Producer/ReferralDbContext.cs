using Microsoft.EntityFrameworkCore;
using Producer.Models;

namespace Producer;

public sealed class ReferralDbContext(DbContextOptions<ReferralDbContext> options) : DbContext(options)
{
    public DbSet<ReferralAccount> ReferralAccounts => Set<ReferralAccount>();
    public DbSet<SyncCheckpoint> SyncCheckpoints => Set<SyncCheckpoint>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<ReferralAccount>(static entity =>
        {
            entity.ToTable("referral_accounts");
            entity.HasKey(static e => e.Id);

            entity.Property(static e => e.Id).HasColumnName("id");
            entity.Property(static e => e.ReferralCode).HasColumnName("referral_code").HasMaxLength(64).IsRequired();
            entity.Property(static e => e.UserName).HasColumnName("user_name").HasMaxLength(100).IsRequired();
            entity.Property(static e => e.InvitedCount).HasColumnName("invited_count");
            entity.Property(static e => e.BonusBalance).HasColumnName("bonus_balance").HasPrecision(18, 2);
            entity.Property(static e => e.Tier).HasColumnName("tier").HasMaxLength(32).IsRequired();
            entity.Property(static e => e.UpdatedAt).HasColumnName("updated_at");

            entity.HasIndex(static e => e.ReferralCode).IsUnique();
            entity.HasIndex(static e => new { e.UpdatedAt, e.Id });
        });

        modelBuilder.Entity<SyncCheckpoint>(static entity =>
        {
            entity.ToTable("sync_checkpoints");
            entity.HasKey(static e => e.StreamName);

            entity.Property(static e => e.StreamName).HasColumnName("stream_name").HasMaxLength(100);
            entity.Property(static e => e.LastProcessedAt).HasColumnName("last_processed_at");
            entity.Property(static e => e.LastProcessedId).HasColumnName("last_processed_id");
        });
    }
}
