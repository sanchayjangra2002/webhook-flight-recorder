# Webhook Flight Recorder

A Java application for capturing webhook requests, inspecting their contents,
and investigating delivery failures.

Captured events are stored in PostgreSQL and delivered through a durable job
queue. Failed deliveries are retried, each attempt is recorded, and events can
be replayed from a browser dashboard.

## Features

- Create receiving endpoints and capture webhook bodies as raw bytes.
- Inspect selected request headers, event metadata, and UTF-8 body previews.
- Save each event and its initial delivery job in one transaction.
- Retry transient failures with exponential backoff.
- Record individual delivery attempts and their outcomes.
- Inspect failed jobs and replay their events.
- Prevent duplicate replay jobs using database-enforced replay tokens.
- Recover expired worker claims and reject stale completion updates.

## Technology

- Java 25
- Spring Boot 4.2.1
- Spring MVC and Thymeleaf
- Spring Data JPA and JdbcTemplate
- PostgreSQL — developed and tested with version 19
- Flyway database migrations
- Maven Wrapper
- JUnit and Mockito

## Architecture

```mermaid
flowchart LR
    Sender[Webhook sender] --> Ingest[Capture API]
    Ingest --> Capture[Transactional capture service]
    Capture --> Events[(webhook_events)]
    Capture --> Jobs[(delivery_jobs)]
    Jobs --> Worker[Delivery worker]
    Events --> Worker
    Worker --> Receiver[Local demo receiver]
    Worker --> Attempts[(delivery_attempts)]
    Dashboard[Thymeleaf dashboard] --> Events
    Dashboard --> Attempts
    Dashboard --> Replay[Replay service]
    Replay --> Jobs
```

### Capture and delivery

1. A sender posts to `/ingest/{endpointId}`.
2. The application stores the event and creates a pending delivery job.
3. A worker claims an eligible job using `FOR UPDATE SKIP LOCKED`.
4. The worker sends the saved body to the receiver.
5. The delivery result updates both the job and its attempt record.

### Reliability behavior

- **Atomic capture:** the event and initial job commit together.
- **Durable queue:** jobs and attempt history live in PostgreSQL.
- **Retries:** HTTP 408, 429, 5xx responses, and I/O failures are retryable.
- **Success:** any HTTP 2xx response completes the job.
- **Attempt limit:** jobs default to five attempts.
- **Backoff:** normal retry delays are 2, 4, 8, and 16 seconds.
- **Claims:** each claim has a token and a 30-second lease.
- **Recovery:** expired claims with attempts remaining can be reclaimed.
- **Stale results:** an expired or replaced claim cannot overwrite the
  current worker's state.
- **Unknown outcomes:** an unfinished expired attempt is marked `UNKNOWN`,
  because the receiver may have received the request before the worker stopped.

Delivery uses **at-least-once semantics**. A receiver may receive the same event
more than once. The worker sends a stable `X-Webhook-Event-Id` header that a
receiver can use for deduplication.

Replay idempotency prevents duplicate queue jobs for the same replay token.
It does not guarantee exactly-once processing at the receiver.

## Local setup

These instructions use Windows PowerShell.

### 1. Prerequisites

Install Java 25 and PostgreSQL, and ensure PostgreSQL is running.

Check Java:

```powershell
java -version
```

Open a terminal in the project root—the directory containing `pom.xml` and
`mvnw.cmd`. Maven is provided by the wrapper.

### 2. Create the databases

Using pgAdmin, create these two databases with owner `postgres`:

| Database | Purpose |
|---|---|
| `webhook_recorder` | Local application data |
| `webhook_recorder_test` | Integration tests |

The default database host and port are `localhost:5432`.

Flyway creates the tables automatically. Do not create them manually.

### 3. Set the application password

Run this command on its own, enter the PostgreSQL password, and press Enter:

```powershell
$taskDbPassword = Read-Host "PostgreSQL password" -AsSecureString
```

Then run:

```powershell
$env:DB_PASSWORD = [System.Net.NetworkCredential]::new("", $taskDbPassword).Password
```

The environment variable applies to this terminal and processes started from it.

### 4. Start the application

In the same terminal:

```powershell
.\mvnw.cmd spring-boot:run
```

Wait for `Started Application`, then open:

- Dashboard: http://localhost:8080/dashboard
- Failed deliveries: http://localhost:8080/dashboard/deliveries/failed
- Database health: http://localhost:8080/actuator/health/database

Stop the application with Ctrl+C.

## Quick demo

Leave the application running. Open a second PowerShell terminal.

### 1. Create an endpoint

```powershell
$taskEndpoint = Invoke-RestMethod `
    -Method Post `
    -Uri 'http://localhost:8080/api/endpoints' `
    -ContentType 'application/json' `
    -Body '{"name":"Payment notifications"}'

$taskEndpoint | ConvertTo-Json
```

### 2. Capture a webhook

Run this in the same second terminal:

```powershell
$taskEvent = Invoke-RestMethod `
    -Method Post `
    -Uri "http://localhost:8080/ingest/$($taskEndpoint.id)" `
    -ContentType 'application/json' `
    -Headers @{ 'X-Event-Id' = 'demo-001' } `
    -Body '{"event":"payment.succeeded","orderId":"order-001"}'

$taskEvent | ConvertTo-Json
```

The response contains the captured event ID.

### 3. Inspect delivery history

Open the dashboard, choose **View captured events**, and open the new event.

The local demo receiver returns 503 for its first two requests after each
application restart, then returns 200. With no competing deliveries, the first
job should show:

| Attempt | HTTP response | Outcome |
|---|---|---|
| 1 | 503 | FAILED |
| 2 | 503 | FAILED |
| 3 | 200 | SUCCEEDED |

Refresh the page after approximately 15 seconds.

The demo receiver's counter is shared across all requests, so later jobs may
succeed on their first attempt.

### 4. Replay the event

Click **Replay webhook** on the event-details page.

A replay creates a new job for the existing event. Previous jobs and attempts
remain available in delivery history.

Repeated submissions with the same form token return the same job. Loading a
fresh event page generates a new token for an intentional replay.

### 5. Demonstrate retry exhaustion

In `DemoReceiverController.java`, temporarily set:

```java
private static final boolean FORCE_FAILURE = true;
```

Save and restart the application, then replay an event.

After its five attempts fail, inspect it on the **Failed deliveries** page.
For an otherwise idle worker, allow roughly 45–60 seconds.

Restore `FORCE_FAILURE` to `false`, save, and restart. Replay the event again
to demonstrate recovery.

The original failed job remains in history even when the new replay succeeds.

## API routes

| Method | Route | Purpose |
|---|---|---|
| POST | `/api/endpoints` | Create a receiving endpoint |
| GET | `/api/endpoints` | List endpoints |
| POST | `/ingest/{endpointId}` | Capture an event and enqueue delivery |
| GET | `/api/endpoints/{endpointId}/events` | List the latest 50 events |
| GET | `/api/events/{eventId}` | Inspect metadata, headers, and body preview |
| GET | `/dashboard` | Browse endpoints |
| GET | `/dashboard/endpoints/{endpointId}/events` | Browse captured events |
| GET | `/dashboard/events/{eventId}` | Inspect an event and delivery history |
| POST | `/dashboard/events/{eventId}/replay` | Submit a replay form |
| GET | `/dashboard/deliveries/failed` | Browse up to 100 failed jobs |

The replay POST expects a form field named `replayToken` containing a UUID.
Reusing a token for a different event returns HTTP 409.

## Tests

The suite uses the separate `webhook_recorder_test` PostgreSQL database.
Background scheduling is disabled through `src/test/resources/application.properties`.

In the test terminal, run this command on its own and enter the database password:

```powershell
$taskTestPassword = Read-Host "PostgreSQL password" -AsSecureString
```

Then:

```powershell
$env:TEST_DB_PASSWORD = [System.Net.NetworkCredential]::new("", $taskTestPassword).Password
```

Run the full suite:

```powershell
.\mvnw.cmd clean test
```

For subsequent runs:

```powershell
.\mvnw.cmd test
```

The current suite contains 13 tests:

| Test class | Tests | Coverage |
|---|---:|---|
| `ApplicationTests` | 1 | Application loading, test database, disabled scheduling |
| `WebhookReplayServiceTest` | 3 | Duplicate tokens, new tokens, completed-job preservation |
| `WebhookReplayConcurrencyTest` | 1 | Concurrent replay requests sharing a token |
| `WebhookCaptureAtomicityTest` | 2 | Successful capture and rollback on an injected queue-write failure |
| `DeliveryWorkerRetryTest` | 3 | Transient errors, retry exhaustion, non-retryable errors |
| `DeliveryWorkerRecoveryTest` | 3 | Expired claims, exhausted claims, stale-worker completion |

Retry tests use a local HTTP receiver and advance job eligibility directly.
They verify retry behavior rather than elapsed backoff timing.

Recovery tests simulate expired database claims; they do not kill a JVM.
The concurrency test coordinates simultaneous callers but does not prove every
possible thread interleaving.

Test reports are written to `target/surefire-reports`.

## Database migrations

Migration scripts are stored in:

```text
src/main/resources/db/migration
```

Once a migration has been applied, keep it unchanged. Add a new versioned
migration for subsequent changes.

V5 and V6 are intentionally empty historical migrations. V7 adds replay-token
uniqueness. Keep all migration files so existing databases continue to validate.

## Current scope and limitations

- This is a local development project with no authentication, tenant isolation,
  or webhook-signature verification.
- Captured and replayed jobs currently target the local demo receiver.
- Ingestion accepts requests with JSON content type, preserves the raw bytes,
  and limits bodies to 256 KiB. It does not validate JSON structure.
- Stored headers are limited to `content-type`, `user-agent`, `x-event-id`,
  and `x-event-type`.
- Outbound requests send the body, content type, and generated
  `X-Webhook-Event-Id`; they do not forward every captured header.
- Incoming requests are not deduplicated using `X-Event-Id`.
- Replay-token uniqueness lasts while the corresponding job is retained.
- Each worker processes one job at a time.
- Dashboard lists are bounded rather than fully paginated.
- Successful replay does not remove or mark the original failed job resolved.
- No automated data-retention policy is implemented.

## Troubleshooting

| Problem | Check |
|---|---|
| `mvnw.cmd` not found | Run the command from the directory containing the wrapper |
| Password authentication failed | Set the password variable in the terminal running the application or tests |
| Port 8080 already in use | Stop the earlier application instance |
| Flyway checksum mismatch | Check whether an applied migration was edited |
| No tests found | Save test classes under `src/test/java` with matching file and class names |
| Dashboard shows unprocessed template content | Open port 8080 through Spring Boot, not VS Code Live Server |

## Planned improvements

- Continuous integration with PostgreSQL
- Authentication and endpoint ownership
- Configurable destinations with outbound-request restrictions
- Pagination and retention policies
- Delivery metrics and operational monitoring