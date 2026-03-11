# Azure Event Hubs — TypeScript Sender & Receiver

End-to-end example that shows how to **produce** events to and **consume**
events from [Azure Event Hubs](https://learn.microsoft.com/azure/event-hubs/)
using the official Azure SDK for JavaScript (v6), written in TypeScript.

| File | Purpose |
|---|---|
| `ts_sender.ts` | Produces events with automatic batching, retry, and timeout |
| `ts_receiver.ts` | Consumes events from all partitions (or one) and checkpoints progress to Azure Blob Storage |

---

## Table of contents

1. [Prerequisites](#1-prerequisites)
2. [Project structure](#2-project-structure)
3. [Dependencies](#3-dependencies)
4. [Install](#4-install)
5. [Configure environment variables](#5-configure-environment-variables)
6. [Run](#6-run)
7. [Code overview — sender](#7-code-overview--sender)
8. [Code overview — receiver](#8-code-overview--receiver)
9. [Interfaces & types](#9-interfaces--types)
10. [Expected output](#10-expected-output)
11. [Troubleshooting](#11-troubleshooting)

---

## 1. Prerequisites

| Requirement | Notes |
|---|---|
| **Node.js 18+** | Verify with `node --version` |
| **npm 9+** | Bundled with Node.js |
| **Azure Event Hubs namespace** | With at least one Event Hub created |
| **Shared Access Policy** | Needs `Send` permission for the sender; `Listen` for the receiver |
| **Azure Storage Account** | Required by the receiver to persist checkpoints |
| **Blob container** | Create a container named `checkpoints` (or any name; set it in the config) |

---

## 2. Project structure

```
typescript/
├── ts_sender.ts              # Event producer
├── ts_receiver.ts            # Event consumer with blob checkpointing
├── package.json              # Dependencies and npm scripts
├── tsconfig.json             # TypeScript compiler options
├── .env.example              # Environment variable template
├── README.md                 # This file
└── dist/                     # Compiled output (created by npm run build)
    ├── ts_sender.js
    └── ts_receiver.js
```

---

## 3. Dependencies

### Runtime

| Package | Version | Role |
|---|---|---|
| `@azure/event-hubs` | `^6.0.3` | Core Event Hubs SDK — producer and consumer clients |
| `@azure/eventhubs-checkpointstore-blob` | `^2.0.0` | Persists consumer checkpoints to Azure Blob Storage |
| `@azure/storage-blob` | `^12.25.0` | Azure Blob Storage client (used by the checkpoint store) |
| `@azure/core-auth` | `^1.10.1` | Shared authentication primitives |
| `ws` | `^8.18.0` | WebSocket transport (used internally by the AMQP layer) |

### Dev

| Package | Version | Role |
|---|---|---|
| `typescript` | `^5.7.2` | TypeScript compiler |
| `tsx` | `^4.19.2` | Runs `.ts` files directly without a compile step |
| `@types/node` | `^22.10.2` | Node.js type definitions |
| `@types/ws` | `^8.5.13` | Type definitions for `ws` |

---

## 4. Install

From the `typescript/` directory:

```sh
npm install
```

---

## 5. Configure environment variables

Copy the template and fill in your real Azure credentials:

```sh
# Linux / macOS
cp .env.example .env

# Windows CMD
copy .env.example .env

# Windows PowerShell
Copy-Item .env.example .env
```

Open `.env` and replace every `<placeholder>` with a real value:

```
# Azure Event Hubs — required by both sender and receiver
EVENT_HUB_CONNECTION_STR=Endpoint=sb://<namespace>.servicebus.windows.net/;SharedAccessKeyName=<policy>;SharedAccessKey=<base64key>
EVENT_HUB_NAME=<your-event-hub-name>

# Azure Blob Storage — required by the receiver for checkpointing
AZURE_STORAGE_CONNECTION_STR=DefaultEndpointsProtocol=https;AccountName=<account>;AccountKey=<key>;EndpointSuffix=core.windows.net
```

The scripts read credentials directly from `process.env`, so the variables
must be exported in the shell before running. If the environment variables are
not set the scripts fall back to placeholder strings that will cause an
authentication error — always set real values before running.

### Export in your shell

#### PowerShell

```powershell
$env:EVENT_HUB_CONNECTION_STR = "Endpoint=sb://<namespace>.servicebus.windows.net/;..."
$env:EVENT_HUB_NAME            = "my-event-hub"
$env:AZURE_STORAGE_CONNECTION_STR = "DefaultEndpointsProtocol=https;AccountName=...;AccountKey=...;EndpointSuffix=core.windows.net"
```

#### Windows CMD

```cmd
set EVENT_HUB_CONNECTION_STR=Endpoint=sb://<namespace>.servicebus.windows.net/;...
set EVENT_HUB_NAME=my-event-hub
set AZURE_STORAGE_CONNECTION_STR=DefaultEndpointsProtocol=https;AccountName=...;AccountKey=...;EndpointSuffix=core.windows.net
```

#### Bash / Zsh

```bash
export EVENT_HUB_CONNECTION_STR='Endpoint=sb://<namespace>.servicebus.windows.net/;...'
export EVENT_HUB_NAME='my-event-hub'
export AZURE_STORAGE_CONNECTION_STR='DefaultEndpointsProtocol=https;AccountName=...;AccountKey=...;EndpointSuffix=core.windows.net'
```

---

## 6. Run

### Available npm scripts

| Script | Underlying command | Description |
|---|---|---|
| `npm run send` | `tsx ts_sender.ts` | Send events (no compile step needed) |
| `npm run receive` | `tsx ts_receiver.ts` | Receive events (no compile step needed) |
| `npm run build` | `tsc -p tsconfig.json` | Compile both files to `./dist/` |
| `npm run start:send` | `node dist/ts_sender.js` | Run the compiled sender |
| `npm run start:receive` | `node dist/ts_receiver.js` | Run the compiled receiver |

### Option A — run directly with `tsx` (recommended for development)

Open two terminals in the `typescript/` directory.

```sh
# Terminal 1 — start the receiver first so it is ready when events arrive
npm run receive

# Terminal 2 — send test events
npm run send
```

### Option B — compile first, then run with Node.js

```sh
# Compile TypeScript → JavaScript into ./dist/
npm run build

# Terminal 1
npm run start:receive

# Terminal 2
npm run start:send
```

---

## 7. Code overview — sender

### `EventHubConfig`

Configuration object passed to the `EventHubSender` constructor.

| Property | Type | Default | Description |
|---|---|---|---|
| `connectionStr` | `string` | — | Event Hubs connection string |
| `eventHubName` | `string` | — | Name of the target Event Hub |
| `timeout` | `number` | `30` | Seconds before `sendEvents` rejects with a timeout error |
| `maxRetries` | `number` | `3` | Maximum number of send attempts per call |

### `EventHubSender` class

#### Constructor

```ts
new EventHubSender(config: EventHubConfig)
```

Creates an `EventHubProducerClient` using the connection string and Event Hub
name. Stores `timeout` and `maxRetries` for use during sends.

#### `sendEvents(events, partitionKey?): Promise<SendResult>`

Converts an array of `EventPayload` objects into AMQP `EventData` messages and
sends them to the hub. Uses `Promise.race` against a hard timeout so the method
always resolves within `config.timeout` seconds. On transient errors the send
is retried up to `config.maxRetries` times with exponential back-off
(capped at 10 s).

Internally delegates batching to `sendAllBatches`.

#### `sendSingleEvent(event, partitionKey?): Promise<SendResult>`

Convenience wrapper around `sendEvents` for a single event.

#### `sendAllBatches(events, partitionKey?) → Promise<number>` _(private)_

Iterates through every `EventData` item and fills `EventDataBatch` objects using
`createBatch` / `tryAdd`. When a batch is full it is flushed with `sendBatch`
and a new batch is started. If a single event is larger than the maximum batch
size a warning is logged and the event is skipped. Returns the total number of
events that were successfully sent.

#### `sendWithRetry(events, partitionKey?, attempt?) → Promise<SendResult>` _(private)_

Wraps `sendAllBatches` with retry logic. On failure the method waits
`min(2^attempt × 1000, 10000)` ms before the next attempt. After
`maxRetries` exhausted attempts it returns a failed `SendResult`.

#### `close(): Promise<void>`

Closes the underlying `EventHubProducerClient`.

### `SendResult` shape

```ts
{
  success: boolean;       // true when at least one batch was sent without error
  eventsSent: number;     // total events that made it into a sent batch
  elapsedTime: number;    // wall-clock seconds for the operation
  partitionKey?: string;  // partition key used, if any
  attempt: number;        // which attempt succeeded (or the last attempt on failure)
  error?: string;         // error message, present only when success is false
}
```

### Sender `main()` walkthrough

1. Reads `EVENT_HUB_CONNECTION_STR` and `EVENT_HUB_NAME` from environment
   variables (`??` fallback to placeholder strings).
2. Creates an `EventHubSender` with `timeout: 30` and `maxRetries: 3`.
3. Calls `sendEvents` with two events (`user_created`, `order_placed`) under
   partition key `"user-123"`.
4. Calls `sendSingleEvent` with one `test` event under partition key
   `"test-key"`.
5. Prints both `SendResult` objects, then calls `close()` in a `finally` block.

---

## 8. Code overview — receiver

### `EventHubReceiverConfig`

Configuration object passed to the `EventHubReceiver` constructor.

| Property | Type | Default | Description |
|---|---|---|---|
| `connectionStr` | `string` | — | Event Hubs connection string |
| `eventHubName` | `string` | — | Name of the Event Hub to consume from |
| `consumerGroup` | `string` | — | Consumer group name (use `EventHubConsumerClient.defaultConsumerGroupName` for `$Default`) |
| `storageConnStr` | `string` | `undefined` | Blob Storage connection string for checkpointing; if omitted, checkpointing is disabled |
| `containerName` | `string` | `undefined` | Blob container name for checkpoints |
| `timeout` | `number` | `30` | Seconds to wait before stopping (used as the wall-clock limit in `receiveEvents`) |
| `maxRetries` | `number` | `3` | Declared in the config interface; not used directly by the receiver (checkpointing is idempotent) |
| `prefetch` | `number` | `100` | Number of events to pre-fetch per partition, passed as `prefetchCount` to `SubscribeOptions` |

### `EventHubReceiver` class

#### Constructor

Creates a `BlobCheckpointStore` backed by a `ContainerClient` when both
`storageConnStr` and `containerName` are provided. Selects the correct
`EventHubConsumerClient` constructor overload — with or without a checkpoint
store — accordingly.

`prefetchCount` is **not** passed to the client constructor; it is passed to
`SubscribeOptions` when `subscribe()` is called, which is where the SDK expects
it.

#### `receiveEvents(handler, maxEvents?, maxWaitTime?): Promise<ReceiveResult>`

Subscribes to **all partitions** using `client.subscribe(handlers, options)`.
Processes incoming events one by one, calling the user-supplied `handler` for
each. On a truthy return value the event's offset is checkpointed with
`context.updateCheckpoint(event)`.

Stops when any of the following happens first:
- `maxEvents` events have been received.
- The wall-clock `timeout` (set in the constructor config) expires.
- `this.running` is set to `false` from outside.

The `maxWaitTimeInSeconds` option passed to `subscribe` controls how long the
SDK waits for a batch from the service before invoking `processEvents` with an
empty array.

#### `receiveFromPartition(partitionId, handler, offset?, maxEvents?): Promise<ReceiveResult>`

Subscribes to a **single partition** using `client.subscribe(partitionId, handlers, options)`.

Start position behaviour:
- When `offset` is provided: starts at `{ offset, isInclusive: false }`.
- When `offset` is omitted: starts at `earliestEventPosition` (the beginning of
  the retained stream).

Runs until `timeout` seconds elapse or `maxEvents` are received.

#### `processEvent(event, context, handler) → Promise<boolean>` _(private)_

Parses `event.body` into an `EventPayload`. The SDK may deliver the body as an
already-parsed object or as a raw JSON string; both cases are handled. Logs the
event id, partition id (from `context.partitionId`), sequence number, offset,
and enqueued time (`event.enqueuedTimeUtc`). Returns the boolean result of
calling `handler`.

#### `getPartitionIds(): Promise<string[]>`

Returns the list of partition ids for the connected Event Hub.

#### `close(): Promise<void>`

Sets `running` to `false` and closes the underlying
`EventHubConsumerClient`.

### `ReceiveResult` shape

```ts
{
  success: boolean;           // false only when an unexpected exception escapes
  eventsReceived: number;     // total events delivered to processEvents
  eventsAcknowledged: number; // events for which updateCheckpoint succeeded
  elapsedTime: number;        // wall-clock seconds for the operation
  errors: string[];           // error messages collected from processError callbacks
  timeout?: boolean;          // reserved field (not set by the current implementation)
  error?: string;             // top-level error message, present only on unexpected failure
}
```

### `EventHandler` type

```ts
type EventHandler = (event: EventPayload) => Promise<boolean>;
```

Return `true` to acknowledge the event (triggers checkpointing). Return `false`
to skip checkpointing — the event will be redelivered on the next run if the
consumer is restarted before a later checkpoint advances past it.

### Built-in `eventHandler` function

The module-level `eventHandler` used in `main()`:

- Logs `Processing event: <id>`.
- Returns `false` (skips checkpointing) for events whose `type` is `"critical"`,
  logging a warning.
- Returns `true` for all other event types.

### Receiver `main()` walkthrough

1. Reads `EVENT_HUB_CONNECTION_STR`, `EVENT_HUB_NAME`, and
   `AZURE_STORAGE_CONNECTION_STR` from environment variables.
2. Creates an `EventHubReceiver` with:
   - `consumerGroup: EventHubConsumerClient.defaultConsumerGroupName`
   - `containerName: "checkpoints"`
   - `timeout: 30`
   - `prefetch: 100`
3. Calls `receiveEvents(eventHandler, 10, 60)` — stops after 10 events or 60 s.
4. Prints the `ReceiveResult`, then calls `close()` in a `finally` block.

---

## 9. Interfaces & types

### `EventPayload`

The application-level event structure used by both sender and receiver.

```ts
interface EventPayload {
  id: string;                        // Unique event identifier, e.g. "evt-001"
  type: string;                      // Event category, e.g. "user_created"
  data: Record<string, unknown>;     // Arbitrary event payload
  timestamp: string;                 // ISO 8601 creation time
}
```

### AMQP envelope (sender)

Each `EventPayload` is serialised as a JSON string in `EventData.body`.
The following AMQP application properties are also set:

| Property | Value |
|---|---|
| `contentType` | `"application/json"` |
| `properties.timestamp` | ISO 8601 send time |
| `properties.eventType` | `event.type` |
| `properties.id` | `event.id` |

---

## 10. Expected output

### Sender

```
Send result: {
  success: true,
  eventsSent: 2,
  elapsedTime: 0.341,
  partitionKey: 'user-123',
  attempt: 1
}
Single event result: {
  success: true,
  eventsSent: 1,
  elapsedTime: 0.112,
  partitionKey: 'test-key',
  attempt: 1
}
```

On a transient error before the final retry is exhausted:

```
Retry attempt 2/3 after 2000ms — reason: <error message>
```

### Receiver

```
Subscribed to partition: 0
Subscribed to partition: 1
Received event: evt-001 from partition 0 (seq=12, offset=480, enqueuedAt=2025-06-01T10:00:00.000Z)
Processing event: evt-001
Checkpointed event seq=12 on partition 0
Received event: evt-002 from partition 0 (seq=13, offset=512, enqueuedAt=2025-06-01T10:00:00.050Z)
Processing event: evt-002
Checkpointed event seq=13 on partition 0
...
Closed partition 0: Shutdown
Closed partition 1: Shutdown
Receive result: {
  success: true,
  eventsReceived: 3,
  eventsAcknowledged: 3,
  elapsedTime: 5.82,
  errors: []
}
```

---

## 11. Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `Error: Connection string malformed` | Placeholder values are still in the connection string | Export real values via the environment variables listed in section 5 |
| `UnauthorizedError` / `AuthorizationFailedError` | SAS policy lacks the required permission | Add `Send` to the sender policy; `Listen` to the receiver policy |
| Receiver exits with `eventsReceived: 0` | No events in the hub, or wrong hub name / consumer group | Run the sender first; verify `EVENT_HUB_NAME` is identical in both terminals |
| Checkpointing always skipped | `storageConnStr` or `containerName` not set | Ensure `AZURE_STORAGE_CONNECTION_STR` is exported and the container exists |
| `BlobNotFound` / storage 404 | Blob container does not exist | Create the container (`checkpoints` by default) in your storage account |
| `Cannot find module '@azure/eventhubs-checkpointstore-blob'` | Dependencies not installed | Run `npm install` |
| Sender process does not exit after finishing | Stale `setTimeout` keeping the event loop alive | Already fixed — `clearTimeout` is called in the `sendEvents` `finally` block |
| `event.type === "critical"` events are never checkpointed | Intentional — the built-in handler returns `false` for critical events | Provide a custom `EventHandler` that returns `true` if you want them checkpointed |