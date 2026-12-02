using System.Text.Json;
using Confluent.Kafka;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Producer.Models;

namespace Producer;

/// <summary>
/// Background worker that polls PostgreSQL for new or modified referral accounts and publishes them to Kafka.
/// </summary>
public sealed class ReferralSyncWorker(
    IDbContextFactory<ReferralDbContext> dbFactory,
    IOptions<ProducerOptions> options,
    ILogger<ReferralSyncWorker> logger) : BackgroundService
{
    private const string StreamName = "referrals-sync";
    private readonly ProducerOptions _options = options.Value;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await EnsureDatabaseReadyAsync(stoppingToken);

        var kafkaConfig = new ProducerConfig
        {
            BootstrapServers = _options.BootstrapServers,
            // Waiting for confirmation from the leader and all synchronized replicas
            Acks = Acks.All,
            EnableIdempotence = true,
            MessageTimeoutMs = 10_000
        };

        using var producer = new ProducerBuilder<int, string>(kafkaConfig).Build();

        var (lastAt, lastId) = await LoadInitialWatermarkAsync(stoppingToken);

        logger.LogInformation(
            "Producer started. Topic={Topic}, BootstrapServers={Servers}, PollInterval={Interval}s, Replay={Replay}, InitialWatermark=({LastAt:O}, {LastId})",
            _options.Topic, _options.BootstrapServers, _options.PollIntervalSeconds, _options.ReplayOnStartup, lastAt, lastId);

        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(_options.PollIntervalSeconds));

        try
        {
            do
            {
                try
                {
                    (lastAt, lastId) = await SyncBatchAsync(producer, lastAt, lastId, stoppingToken);
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception ex)
                {
                    logger.LogError(ex, "Sync iteration failed. Retrying on next tick.");
                }
            }
            while (await timer.WaitForNextTickAsync(stoppingToken));
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Ctrl+C / SIGTERM
        }
        finally
        {
            producer.Flush(TimeSpan.FromSeconds(5));
            logger.LogInformation("Producer stopped gracefully.");
        }
    }

    private async Task EnsureDatabaseReadyAsync(CancellationToken ct)
    {
        await using var db = await dbFactory.CreateDbContextAsync(ct);
        await db.Database.EnsureCreatedAsync(ct);
    }

    private async Task<(DateTime LastAt, int LastId)> LoadInitialWatermarkAsync(CancellationToken ct)
    {
        if (_options.ReplayOnStartup)
        {
            return (DateTime.UnixEpoch, 0);
        }

        await using var db = await dbFactory.CreateDbContextAsync(ct);
        var checkpoint = await db.SyncCheckpoints
            .AsNoTracking()
            .FirstOrDefaultAsync(static c => c.StreamName == StreamName, ct);

        return checkpoint is null
            ? (DateTime.UnixEpoch, 0)
            : (checkpoint.LastProcessedAt, checkpoint.LastProcessedId);
    }

    private async Task<(DateTime LastAt, int LastId)> SyncBatchAsync(
        IProducer<int, string> producer,
        DateTime lastAt,
        int lastId,
        CancellationToken ct)
    {
        await using var db = await dbFactory.CreateDbContextAsync(ct);

        var changedAccounts = await db.ReferralAccounts
            .AsNoTracking()
            .Where(a => a.UpdatedAt > lastAt || (a.UpdatedAt == lastAt && a.Id > lastId))
            .OrderBy(static a => a.UpdatedAt)
            .ThenBy(static a => a.Id)
            .Take(_options.BatchSize)
            .ToListAsync(ct);

        if (changedAccounts.Count == 0)
        {
            return (lastAt, lastId);
        }

        DateTime? deliveredAt = null;
        var deliveredId = 0;

        try
        {
            foreach (var account in changedAccounts)
            {
                var payload = new ReferralSyncMessage(
                    account.Id,
                    account.ReferralCode,
                    account.UserName,
                    account.InvitedCount,
                    account.BonusBalance,
                    account.Tier,
                    account.UpdatedAt);

                var json = JsonSerializer.Serialize(payload, JsonSerializerOptions.Web);

                var message = new Message<int, string>
                {
                    Key = account.Id, // all changes of the paticipant to the same partition
                    Value = json
                };

                var result = await producer.ProduceAsync(_options.Topic, message, ct);

                deliveredAt = account.UpdatedAt;
                deliveredId = account.Id;

                logger.LogInformation(
                    "Published Id={Id} ({Code}, Tier={Tier}, Bonus={Bonus}) -> Partition={Partition}, Offset={Offset}",
                    account.Id, account.ReferralCode, account.Tier, account.BonusBalance,
                    result.Partition.Value, result.Offset.Value);
            }
        }
        finally
        {
            if (deliveredAt.HasValue)
            {
                await SaveWatermarkAsync(db, deliveredAt.Value, deliveredId, CancellationToken.None);
            }
        }

        return deliveredAt.HasValue ? (deliveredAt.Value, deliveredId) : (lastAt, lastId);
    }

    private static async Task SaveWatermarkAsync(
        ReferralDbContext db,
        DateTime lastAt,
        int lastId,
        CancellationToken ct)
    {
        var checkpoint = await db.SyncCheckpoints
            .FirstOrDefaultAsync(static c => c.StreamName == StreamName, ct);

        if (checkpoint is null)
        {
            db.SyncCheckpoints.Add(new SyncCheckpoint
            {
                StreamName = StreamName,
                LastProcessedAt = lastAt,
                LastProcessedId = lastId
            });
        }
        else
        {
            checkpoint.LastProcessedAt = lastAt;
            checkpoint.LastProcessedId = lastId;
        }

        await db.SaveChangesAsync(ct);
    }
}
