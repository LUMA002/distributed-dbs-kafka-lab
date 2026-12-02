using System.Text.Json;
using Confluent.Kafka;
using Consumer.Models;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MongoDB.Driver;

namespace Consumer;

/// <summary>
/// Background worker that consumes referral events from Kafka and performs idempotent upserts into MongoDB.
/// </summary>
public sealed class ReferralConsumerWorker(
    IMongoCollection<ReferralDocument> collection,
    IOptions<ConsumerOptions> options,
    ILogger<ReferralConsumerWorker> logger) : BackgroundService
{
    private static readonly ReplaceOptions UpsertOptions = new() { IsUpsert = true };
    private readonly ConsumerOptions _options = options.Value;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await Task.Yield();

        var kafkaConfig = new ConsumerConfig
        {
            BootstrapServers = _options.BootstrapServers,
            GroupId = _options.GroupId,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false
        };

        using var consumer = new ConsumerBuilder<int, string>(kafkaConfig).Build();
        consumer.Subscribe(_options.Topic);

        logger.LogInformation(
            "Consumer started. Topic={Topic}, GroupId={GroupId}, BootstrapServers={Servers}, Mongo={Database}.{Collection}",
            _options.Topic, _options.GroupId, _options.BootstrapServers, _options.MongoDatabase, _options.MongoCollection);

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                ConsumeResult<int, string>? consumeResult;
                try
                {
                    consumeResult = consumer.Consume(TimeSpan.FromMilliseconds(500));
                }
                catch (ConsumeException ex)
                {
                    logger.LogError(ex, "Kafka consume error: {Reason}", ex.Error.Reason);
                    await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
                    continue;
                }

                if (consumeResult is null)
                {
                    continue;
                }

                await ProcessMessageAsync(consumer, consumeResult, stoppingToken);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Ctrl+C / SIGTERM
        }
        finally
        {
            consumer.Close();
            logger.LogInformation("Consumer stopped gracefully.");
        }
    }

    private async Task ProcessMessageAsync(
        IConsumer<int, string> consumer,
        ConsumeResult<int, string> consumeResult,
        CancellationToken ct)
    {
        ReferralSyncMessage? payload;
        try
        {
            payload = JsonSerializer.Deserialize<ReferralSyncMessage>(
                consumeResult.Message.Value,
                JsonSerializerOptions.Web);
        }
        catch (JsonException ex)
        {
            logger.LogWarning(
                ex,
                "Skipping malformed JSON at Partition={Partition}, Offset={Offset}",
                consumeResult.Partition.Value, consumeResult.Offset.Value);
            consumer.Commit(consumeResult);
            return;
        }

        if (payload is null || payload.Id <= 0)
        {
            logger.LogWarning(
                "Skipping empty or invalid payload at Partition={Partition}, Offset={Offset}",
                consumeResult.Partition.Value, consumeResult.Offset.Value);
            consumer.Commit(consumeResult);
            return;
        }

        var document = new ReferralDocument
        {
            Id = payload.Id,
            ReferralCode = payload.ReferralCode,
            UserName = payload.UserName,
            InvitedCount = payload.InvitedCount,
            BonusBalance = payload.BonusBalance,
            Tier = payload.Tier,
            UpdatedAt = payload.UpdatedAt,
            SyncedAtUtc = DateTime.UtcNow
        };

        try
        {
            var filter = Builders<ReferralDocument>.Filter.Eq(static d => d.Id, document.Id);
            var replaceResult = await collection.ReplaceOneAsync(filter, document, UpsertOptions, ct);

            consumer.Commit(consumeResult);

            var action = replaceResult.UpsertedId is not null ? "INSERTED" : "UPDATED";
            logger.LogInformation(
                "MongoDB {Action} Id={Id} ({Code}, Tier={Tier}, Bonus={Bonus}) <- Partition={Partition}, Offset={Offset}",
                action, document.Id, document.ReferralCode, document.Tier, document.BonusBalance,
                consumeResult.Partition.Value, consumeResult.Offset.Value);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            // if MongoDB is not available - don't commit offset and return the cursor back to the same message
            logger.LogError(
                ex,
                "MongoDB upsert failed for Id={Id} at Partition={Partition}, Offset={Offset}. Offset NOT committed; retrying in 3s.",
                document.Id, consumeResult.Partition.Value, consumeResult.Offset.Value);

            consumer.Seek(consumeResult.TopicPartitionOffset);
            await Task.Delay(TimeSpan.FromSeconds(3), ct);
        }
    }
}
