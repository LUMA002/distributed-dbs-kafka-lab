# Referral Hub (SQL -> Kafka -> MongoDB)

.NET 10 project for syncing referral account records from PostgreSQL to MongoDB via Apache Kafka:

`PostgreSQL -> Producer -> Kafka (referrals) -> Consumer -> MongoDB`

## Project layout

- `Producer/` - background worker using EF Core (`Npgsql`) to poll `referral_accounts` by a `(updated_at, id)` watermark stored in `sync_checkpoints`. Serializes changes to JSON and publishes to Kafka with `Key = Id`, `Acks = All`, and `EnableIdempotence = true`. Supports `--replay` to re-send all existing SQL rows.
- `Consumer/` - background worker subscribed to `referrals` (`GroupId: referral-mongo-sync`) with manual offset commits (`EnableAutoCommit = false`). Performs idempotent `upsert` into MongoDB using the SQL `Id` as `_id` so duplicate deliveries do not create duplicate documents, and commits the offset only after MongoDB confirms the write.

## Prerequisites

- .NET 10 SDK (pinned via `global.json`)
- Docker Desktop

## Running locally

### 1. Start infrastructure

```bash
docker compose up -d
docker compose ps -a
```

Wait until `postgres`, `kafka`, and `mongo` show `healthy` and `kafka-init` finishes with exit code `0` (creates the `referrals` topic with 3 partitions).

Local ports and UIs:
- PostgreSQL: `localhost:5439` / Adminer at http://localhost:8080 (`Server: postgres`, `User/Pass: postgres/postgres`, `DB: referral_hub`)
- Kafka: `localhost:9092` / Kafbat UI at http://localhost:8081 (switch `Key Serde` to `Int32` in the topic Messages tab to read integer keys)
- MongoDB: `localhost:27018` / Mongo Express at http://localhost:8082

> Note on viewing MongoDB: `mongo-express` can occasionally hang or fail to refresh properly with MongoDB 8. It is a good idea to keep **MongoDB Compass** connected to `mongodb://localhost:27018` (or use `mongosh` from the CLI below) as a reliable alternative.

### 2. Run services

Run Consumer and Producer in two separate terminals from the solution root:

```bash
dotnet run --project Consumer/Consumer.csproj
```

```bash
dotnet run --project Producer/Producer.csproj
```

To re-publish all existing rows from PostgreSQL and verify that repeated messages do not create duplicates in MongoDB:

```bash
dotnet run --project Producer/Producer.csproj -- --replay
```

### 3. Useful CLI commands

```bash
# Check Kafka topic partitions and ISR state
docker exec referral-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic referrals

# Read raw messages from Kafka with keys
docker exec referral-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic referrals --from-beginning --property print.key=true

# Inspect synced documents directly in MongoDB (handy if mongo-express glitches)
docker exec referral-mongo mongosh --quiet referral_hub --eval "db.referrals.find().sort({_id: 1}).toArray()"

# Stop containers (keep volumes) / full reset (remove volumes)
docker compose down
docker compose down -v
```
