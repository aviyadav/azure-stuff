# Azure Event Hub Acknowledgement Example (Python)

An async Python example demonstrating how to **send** events to Azure Event Hub and **receive** them with checkpoint-based acknowledgement backed by Azure Blob Storage.

---

## Architecture

```
┌────────────────┐         ┌──────────────────┐         ┌─────────────────┐
│                │  send_   │                  │  receive │                 │
│  python_sender │──batch──▶│  Azure Event Hub │────────▶│ python_receiver │
│                │         │                  │         │                 │
└────────────────┘         └──────────────────┘         └────────┬────────┘
                                                                 │
                                                          checkpoint
                                                                 │
                                                        ┌────────▼────────┐
                                                        │  Azure Blob     │
                                                        │  Storage        │
                                                        │  (checkpoints)  │
                                                        └─────────────────┘
```

### Components

| File | Role |
|------|------|
| `python_sender.py` | Creates an `EventHubProducerClient`, batches JSON events, and sends them with retry + timeout logic via `send_batch()`. |
| `python_receiver.py` | Creates an `EventHubConsumerClient` backed by a `BlobCheckpointStore`. Receives events across all partitions, delegates to a handler, and checkpoints on success. |
| `.env` | Holds connection strings and optional config. Loaded at runtime by `python-dotenv`. |
| `requirements.txt` | Pinned Python dependencies. |

---

## Prerequisites

- **Python 3.9+**
- An **Azure Event Hub** namespace with at least one Event Hub instance.
- An **Azure Storage Account** with a Blob container (used by the receiver for checkpointing).
- Appropriate **SAS policies**:
  - Sender requires the **Send** claim.
  - Receiver requires the **Listen** claim.

---

## Dependencies

Defined in `requirements.txt`:

| Package | Purpose |
|---------|---------|
| `azure-eventhub>=5.11.0` | Event Hub producer and consumer clients |
| `azure-eventhub-checkpointstoreblob-aio>=1.1.4` | Async Blob-backed checkpoint store (`azure.eventhub.extensions.checkpointstoreblobaio`) |
| `azure-storage-blob>=12.19.0` | Underlying Blob Storage SDK |
| `python-dotenv>=1.0.1` | Loads `.env` file into `os.environ` |

---

## Setup

### 1) Create and activate a virtual environment

#### Windows — PowerShell

```powershell
cd python
python -m venv .venv
.venv\Scripts\Activate.ps1
```

#### Windows — cmd

```cmd
cd python
python -m venv .venv
.venv\Scripts\activate.bat
```

#### Linux / macOS

```bash
cd python
python3 -m venv .venv
source .venv/bin/activate
```

### 2) Install dependencies

```bash
pip install -r requirements.txt
```

### 3) Configure the `.env` file

A template `.env` is included in this folder. Open it and replace every `<placeholder>` with real values:

| Variable | Required By | Description |
|----------|-------------|-------------|
| `EVENT_HUB_CONNECTION_STR` | Sender + Receiver | Event Hub namespace connection string. Format: `Endpoint=sb://<namespace>.servicebus.windows.net/;SharedAccessKeyName=<key_name>;SharedAccessKey=<key>` |
| `EVENT_HUB_NAME` | Sender + Receiver | Name of the Event Hub instance. |
| `AZURE_STORAGE_CONNECTION_STR` | Receiver | Blob Storage connection string used for checkpoint store. Format: `DefaultEndpointsProtocol=https;AccountName=<account>;AccountKey=<key>;EndpointSuffix=core.windows.net` |
| `EVENT_HUB_CONSUMER_GROUP` | Receiver (optional) | Consumer group name. Defaults to `$Default`. |
| `CHECKPOINT_CONTAINER_NAME` | Receiver (optional) | Blob container name for checkpoints. Defaults to `checkpoints`. |

> **Security note:** Never commit `.env` with real secrets. Add it to `.gitignore`.

---

## Running the Programs

### Start the receiver first

Open a terminal, activate the virtual environment, and run:

```bash
python python_receiver.py
```

The receiver will:
1. Connect to Event Hub and Blob Storage.
2. Discover all partitions via `get_partition_ids()`.
3. Listen for events on every partition concurrently.
4. For each event, invoke the handler — if it returns `True`, the event is checkpointed (acknowledged).
5. Stop after receiving `max_events` (default 10) or on timeout.

### Then start the sender

Open a second terminal, activate the virtual environment, and run:

```bash
python python_sender.py
```

The sender will:
1. Connect to Event Hub.
2. Batch two sample events (`user_created`, `order_placed`) and send them with partition key `user-123`.
3. Send a single standalone event with partition key `test-key`.
4. Log the result of each send operation.

---

## What to Expect

### Sender output

```
INFO:__main__:Sent 2 events in 0.45s
Send result: {'success': True, 'events_sent': 2, 'elapsed_time': 0.45, 'partition_key': 'user-123', 'attempt': 1}
INFO:__main__:Sent 1 events in 0.12s
Single event result: {'success': True, 'events_sent': 1, 'elapsed_time': 0.12, 'partition_key': 'test-key', 'attempt': 1}
```

### Receiver output

```
INFO:__main__:Receiving from partitions: ['0', '1', '2', '3']
INFO:__main__:Received event: evt-001 from partition 2
INFO:__main__:Processing event: {'id': 'evt-001', 'type': 'user_created', ...}
INFO:__main__:Received event: evt-002 from partition 2
INFO:__main__:Processing event: {'id': 'evt-002', 'type': 'order_placed', ...}
Receive result: {'success': True, 'events_received': 3, 'events_acknowledged': 3, ...}
```

- Events with `"type": "critical"` will **not** be checkpointed (the sample handler returns `False`), simulating a processing failure.
- All other event types are checkpointed (acknowledged) on success.

---

## Troubleshooting

| Symptom | Cause | Fix |
|---------|-------|-----|
| `ModuleNotFoundError: No module named 'dotenv'` | Dependencies not installed | Run `pip install -r requirements.txt` inside the activated venv |
| `ModuleNotFoundError: No module named 'azure.eventhub'` | Dependencies not installed or wrong venv | Activate the correct venv, then `pip install -r requirements.txt` |
| `ImportError: cannot import name 'BlobCheckpointStore'` | Outdated `azure-eventhub-checkpointstoreblob-aio` | Run `pip install --upgrade azure-eventhub-checkpointstoreblob-aio` |
| `AuthenticationError` or connection refused | Bad connection string | Verify `EVENT_HUB_CONNECTION_STR` in `.env` and SAS policy permissions |
| Receiver hangs with no events | Sender hasn't run yet, or wrong Event Hub name | Confirm `EVENT_HUB_NAME` matches in both `.env` entries; run sender first |
| Checkpointing fails | Missing or invalid storage connection string | Verify `AZURE_STORAGE_CONNECTION_STR` and that the blob container exists |
| `TimeoutError` on send | Network or firewall blocking AMQP (port 5671) | Check firewall rules; consider switching to `TransportType.AmqpOverWebsocket` |

---

## Project Structure

```
python/
├── .env                   # Environment variables (connection strings, config)
├── requirements.txt       # Python dependencies
├── python_sender.py       # Async Event Hub producer with retry logic
├── python_receiver.py     # Async Event Hub consumer with checkpoint acknowledgement
└── README.md              # This file
```