# Azure Event Hub — Bun + TypeScript

Send and receive messages to/from an Azure Event Hub topic using [Bun](https://bun.sh) and TypeScript.

---

## Project Structure

```
bun/
├── ts_sender.ts                   # Sends batched events to Event Hub
├── ts_receiver.ts                 # Receives and checkpoints events from Event Hub
├── .env                           # Local environment variables (never commit this)
├── .env.example                   # Safe template to copy from
├── package.json                   # Bun project manifest and scripts
├── tsconfig.json                  # TypeScript configuration
├── bun.lock                       # Bun lockfile (commit this)
└── README.md                      # This file
```

---

## Prerequisites

| Tool | Minimum version | Install |
|------|----------------|---------|
| [Bun](https://bun.sh) | 1.0+ | `curl -fsSL https://bun.sh/install \| bash` (macOS/Linux) or `powershell -c "irm bun.sh/install.ps1 \| iex"` (Windows) |
| Azure Event Hub namespace | — | [Azure Portal](https://portal.azure.com) |
| Azure Storage account | — | Required by the **receiver** for offset checkpointing |

---

## Azure Resources You Need

### 1. Event Hub Namespace + Event Hub

1. In the [Azure Portal](https://portal.azure.com), create an **Event Hubs Namespace**.
2. Inside the namespace, create an **Event Hub** (this is your "topic").
3. Go to **Shared access policies** → select (or create) a policy with **Send + Listen** claims.
4. Copy the **Connection string – primary key**.

### 2. Azure Storage Account + Blob Container (receiver only)

The receiver uses Azure Blob Storage to persist consumer-group checkpoints so it can resume from where it left off after a restart.

1. Create a **Storage Account** (General Purpose v2, LRS is fine).
2. Go to **Access keys** → copy **Connection string**.
3. Create a **Blob container** named `checkpoints` (or any name — set it in `.env`).

---

## Configuration

### 1. Copy the example file

```sh
cp .env.example .env
```

### 2. Fill in your values

Open `.env` and replace every `<placeholder>` with your real values:

```
# Azure Event Hub Configuration
EVENT_HUB_CONNECTION_STR=Endpoint=sb://<namespace>.servicebus.windows.net/;SharedAccessKeyName=<key_name>;SharedAccessKey=<base64_key>=;EntityPath=<event_hub_name>
EVENT_HUB_NAME=<event_hub_name>

# Azure Blob Storage — used by the receiver for checkpointing
AZURE_STORAGE_CONNECTION_STR=DefaultEndpointsProtocol=https;AccountName=<account_name>;AccountKey=<base64_key>=;EndpointSuffix=core.windows.net
AZURE_STORAGE_CONTAINER_NAME=checkpoints
```

> **Security note:** `.env` is listed in `.gitignore` and must never be committed to source control.
> Only `.env.example` (which contains no real secrets) should be committed.

### Environment Variables Reference

| Variable | Required by | Description |
|----------|-------------|-------------|
| `EVENT_HUB_CONNECTION_STR` | sender, receiver | Full connection string for the Event Hub namespace |
| `EVENT_HUB_NAME` | sender, receiver | Name of the specific Event Hub (topic) |
| `AZURE_STORAGE_CONNECTION_STR` | receiver | Blob Storage connection string for checkpointing |
| `AZURE_STORAGE_CONTAINER_NAME` | receiver | Blob container name (defaults to `checkpoints`) |

---

## Setup

### Install dependencies

```sh
bun install
```

This installs all packages declared in `package.json` into `node_modules/` and writes (or updates) `bun.lock`.

### Verify TypeScript types (optional)

```sh
bun run tsc --noEmit
```

A clean run produces no output and exits with code `0`.

---

## Running

### Send events

```sh
bun run send
```

Equivalent to `bun run ts_sender.ts`.

What it does:
- Connects to the Event Hub using `EVENT_HUB_CONNECTION_STR` and `EVENT_HUB_NAME`.
- Sends a batch of two test events (`user_created`, `order_placed`) with partition key `user-123`.
- Sends one additional single event (`test`) with partition key `test-key`.
- Retries up to 3 times with exponential back-off on transient failures.
- Prints a `SendResult` object for each operation.

Expected successful output:

```
Send result: {
  success: true,
  eventsSent: 2,
  elapsedTime: 0.412,
  partitionKey: "user-123",
  attempt: 1,
}
Single event result: {
  success: true,
  eventsSent: 1,
  elapsedTime: 0.187,
  partitionKey: "test-key",
  attempt: 1,
}
```

### Receive events

```sh
bun run receive
```

Equivalent to `bun run ts_receiver.ts`.

What it does:
- Connects to the Event Hub and subscribes to **all partitions** using the default consumer group (`$Default`).
- Uses Azure Blob Storage to checkpoint each successfully processed event.
- Receives up to 10 events (configurable in `main()`) within a 60-second window.
- Logs every received event along with its partition, sequence number, and offset.
- Prints a `ReceiveResult` object at the end.

Expected successful output:

```
Subscribed to partition: 0
Subscribed to partition: 1
Received event: evt-001 from partition 0 (seq=0, offset=0, enqueuedAt=...)
Processing event: evt-001
Checkpointed event seq=0 on partition 0
...
Receive result: {
  success: true,
  eventsReceived: 3,
  eventsAcknowledged: 3,
  elapsedTime: 5.213,
  errors: [],
}
```

---

## Dependency Management

### Add a new package

```sh
bun add <package-name>
```

### Add a dev-only package

```sh
bun add -d <package-name>
```

### Remove a package

```sh
bun remove <package-name>
```

### Update all packages to their latest compatible versions

```sh
bun update
```

### Reproduce a clean install from the lockfile (CI / fresh clone)

```sh
bun install --frozen-lockfile
```

---

## Key Dependencies

| Package | Version | Purpose |
|---------|---------|---------|
| `@azure/event-hubs` | ^6.0.3 | Event Hub producer and consumer clients |
| `@azure/eventhubs-checkpointstore-blob` | ^2.0.0 | Persists consumer checkpoints in Azure Blob Storage |
| `@azure/storage-blob` | ^12.31.0 | Azure Blob Storage client (used by checkpoint store) |
| `typescript` | ^5.8.3 | Type checking |
| `bun-types` | ^1.3.10 | Bun-specific type definitions |
| `@types/node` | ^22.15.29 | Node.js type definitions |

---

## Troubleshooting

### `getaddrinfo ENOTFOUND`
The Event Hub namespace hostname cannot be resolved. Check that:
- `EVENT_HUB_CONNECTION_STR` in `.env` contains your real namespace (not a `<placeholder>`).
- Your machine has internet access and can reach `*.servicebus.windows.net`.

### `Missing required env var: EVENT_HUB_CONNECTION_STR`
Bun did not find a value for this variable. Ensure:
- `.env` exists in the same directory as the script.
- The variable name is spelled exactly as shown above (case-sensitive).

### `AuthenticationFailedError` or `401`
The Shared Access Key is wrong or the policy does not have the required claims:
- **Sender** requires the **Send** claim.
- **Receiver** requires the **Listen** claim.

### `ContainerNotFound` (receiver)
The blob container named in `AZURE_STORAGE_CONTAINER_NAME` does not exist yet.
Create it in the Azure Portal, or run this one-time Azure CLI command:

```sh
az storage container create \
  --name checkpoints \
  --connection-string "<your AZURE_STORAGE_CONNECTION_STR>"
```

### `bun install` fails with `EPERM` on Windows
Bun's global cache directory may be locked by another process (antivirus or Windows Defender).
Try:

```sh
bun install --no-cache
```

Or temporarily exclude `%USERPROFILE%\.bun` from real-time antivirus scanning.

---

## How It Works

### Sender (`ts_sender.ts`)

```
EventHubSender
  └─ sendEvents(events, partitionKey)
       └─ sendWithRetry()          ← exponential back-off, up to maxRetries
            └─ sendAllBatches()    ← splits events across SDK-sized batches
                 └─ client.sendBatch()
```

- Events are serialised to JSON and wrapped with metadata properties (`id`, `eventType`, `timestamp`).
- If a single event exceeds the maximum AMQP frame size, it is skipped with a warning rather than crashing.
- A configurable hard timeout (`timeout` seconds, default 30) prevents the process from hanging.

### Receiver (`ts_receiver.ts`)

```
EventHubReceiver
  └─ receiveEvents(handler, maxEvents, maxWaitTime)
       └─ client.subscribe(handlers, options)
            ├─ processEvents()     ← called per batch per partition
            │    └─ processEvent() ← deserialises body, calls user handler
            │         └─ context.updateCheckpoint()  ← on success
            └─ processError()      ← logs partition-level errors
```

- When `AZURE_STORAGE_CONNECTION_STR` is supplied, a `BlobCheckpointStore` is created and passed to `EventHubConsumerClient`, enabling durable offset tracking across restarts.
- When no storage credentials are provided, in-memory tracking is used (offsets are lost on restart).
```

Now let me create the `.gitignore` file since it's also referenced in the README: