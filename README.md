# Kafka Messaging API

Two independent .NET 10 applications connected through Apache Kafka.

| App | Type | Role |
|---|---|---|
| [`src/Publisher.Api`](src/Publisher.Api) | ASP.NET Core Web API | Validates a message and publishes it to a Kafka topic |
| [`src/Consumer.Services`](src/Consumer.Services) | .NET Worker Service | Consumes the topic and stores messages in SQL Server |

```
Client -> POST /api/messages -> Publisher.Api -> Kafka topic "messages" -> Consumer.Services -> SQL Server (KafkaMessages table)
```

## Prerequisites

- [.NET 10 SDK](https://dotnet.microsoft.com/download)
- Docker (for Kafka) or any reachable Kafka broker
- SQL Server LocalDB (`(localdb)\MSSQLLocalDB`) with an empty database named `Messages`
- EF Core CLI: `dotnet tool install --global dotnet-ef`

## Setup

1. **Start Kafka**

   ```powershell
   docker compose up -d
   ```

2. **Configuration** lives in each project's `appsettings.json` (section `Kafka`, plus `ConnectionStrings:MessagesDb` in the consumer). Nothing is hardcoded in C#. The default LocalDB connection string uses Windows authentication, so it contains no password. For a SQL login, never commit the password; override it with user secrets or an environment variable:

   ```powershell
   dotnet user-secrets set "ConnectionStrings:MessagesDb" "<connection string>" --project src\Consumer.Services
   # or
   $env:ConnectionStrings__MessagesDb = "<connection string>"
   ```

   Kafka settings can be overridden the same way, e.g. `$env:Kafka__BootstrapServers = "host:9092"`.

3. **Create the database schema** (one-time; the consumer also applies pending migrations on startup):

   ```powershell
   dotnet ef migrations add InitialCreate --project src\Consumer.Services --output-dir Data\Migrations
   dotnet ef database update --project src\Consumer.Services
   ```

   Once `InitialCreate` exists, only run the `migrations add` step again after changing the model.

## Run

In two terminals:

```powershell
dotnet run --project src\Consumer.Services
dotnet run --project src\Publisher.Api --launch-profile https
```

The Publisher opens Swagger UI at `https://localhost:7285/swagger`. Or use curl:

```powershell
curl -X POST http://localhost:5096/api/messages -H "Content-Type: application/json" -d '{"sender":"alice","content":"hello kafka"}'
```

Responses: `202` with `messageId`, `topic`, `partition`, `offset`; `400` for invalid input; `503` if Kafka is unavailable.

Verify: `SELECT * FROM KafkaMessages` in the `Messages` database.

## Kafka concepts used

- **Topic** - a named, append-only log (`messages`). The Publisher creates it on startup if missing (3 partitions, replication factor 1 for a single broker).
- **Partition** - a topic is split into partitions for parallelism. Order is guaranteed only within a partition. The Publisher uses the sender as the message key, so one sender's messages always land in the same partition and stay ordered.
- **Offset** - the position of a message within a partition. Stored per row in the `KafkaMessages` table (`Topic`, `Partition`, `Offset`) for traceability.
- **Consumer group** - consumers sharing a `GroupId` split the partitions between them; each message is processed by one consumer in the group. Running more instances (up to the partition count) scales consumption. A different group id receives all messages again.

## Offset management

Auto-commit is disabled. The consumer commits an offset only **after** the message is saved to SQL Server:

- Crash before commit -> the message is redelivered (at-least-once, no data loss).
- Database down -> offset not committed, consumer seeks back and retries every 5 seconds.
- Malformed JSON (poison message) -> logged, offset committed, skipped so it cannot block the partition.
- `AutoOffsetReset=Earliest` -> a new consumer group starts from the beginning of the topic.

## Preventing duplicate records

At-least-once delivery means a message can be consumed more than once (crash between save and commit, rebalance, retry). Duplicates are prevented by making the write idempotent:

1. The Publisher assigns each message a unique `MessageId` (GUID) inside the payload.
2. The `KafkaMessages` table has a **unique index on `MessageId`**.
3. [`SqlMessageStore`](src/Consumer.Services/Data/SqlMessageStore.cs) first checks whether the id exists, and also treats a unique-constraint violation (SQL error 2601/2627) as "already stored". The index is the real guarantee when two consumers race.

A redelivered message is logged as a duplicate, not inserted twice, and its offset is still committed.

## Project structure

```
src/Publisher.Api
  Configuration/KafkaOptions.cs       Strongly-typed Kafka configuration
  Controllers/MessagesController.cs   HTTP endpoint and validation responses
  Interfaces/IMessagePublisher.cs     Publisher abstraction
  Middleware/GlobalExceptionMiddleware.cs  Logs unhandled exceptions, returns 500
  Models/                             Request DTO, message envelope, response
  Services/KafkaTopicInitializer.cs   Creates the topic on startup
  Services/KafkaMessagePublisher.cs   Kafka producer (IMessagePublisher)
src/Consumer.Services
  MessageConsumerService.cs           Consume loop and offset commits
  MessageHandler.cs                   Deserialize and delegate to the store
  Data/                               DbContext, entity, IMessageStore, migrations
  DatabaseMigrator.cs                 Applies migrations before consuming
  Kafka/KafkaOptions.cs               Strongly-typed Kafka configuration
src/Tests
  Publisher.Api.Tests                 Controller and middleware tests
  Consumer.Services.Tests               Message handler and store tests
```

All collaborators are injected through the built-in DI container; Kafka and database configuration is bound from configuration and kept out of the business logic.

## Run the unit tests

```powershell
dotnet test KafkaMessaging.slnx
```

The tests live in [`src/Tests`](src/Tests) (xUnit, NSubstitute, EF Core InMemory) and need neither Kafka nor SQL Server.

- **Publisher.Api.Tests** - `MessagesController` (202 on success, 400 for blank sender or content, 503 when Kafka fails) and `GlobalExceptionMiddleware` (500 without leaking details, client-abort handling).
- **Consumer.Services.Tests** - `MessageHandler` (valid, duplicate, invalid JSON, store failure) and `SqlMessageStore` (saves all fields, same `MessageId` stored once).

The InMemory database does not enforce the unique index, so the SQL unique-violation path is not covered by unit tests; it needs a real SQL Server.
