# Azure Event Hub – Rust Producer & Consumer

A complete Rust project that demonstrates sending and receiving structured JSON
messages to/from an **Azure Event Hub** topic using the official
[`azure_messaging_eventhubs`](https://crates.io/crates/azure_messaging_eventhubs) SDK.

---

## Table of Contents

- [Project Structure](#project-structure)
- [Prerequisites](#prerequisites)
- [Azure Setup](#azure-setup)
- [Project Setup](#project-setup)
- [Configuration (.env)](#configuration-env)
- [Managing Dependencies](#managing-dependencies)
- [Running the Programs](#running-the-programs)
- [Authentication Options](#authentication-options)
- [Understanding the Code](#understanding-the-code)
- [Troubleshooting](#troubleshooting)

---

## Project Structure

```
azure-event-hub/
├── .env.example          # Configuration template (copy to .env)
├── .gitignore
├── Cargo.toml            # Dependencies & binary targets
├── README.md
└── src/
    ├── lib.rs            # Shared: AppConfig, EventMessage, logging helpers
    ├── main.rs           # Stub entry-point (usage hint)
    └── bin/
        ├── producer.rs   # Sends events to the Event Hub
        └── consumer.rs   # Receives events from all partitions
```

### Two Binaries

| Binary     | Command                       | Description                                      |
|------------|-------------------------------|--------------------------------------------------|
| `producer` | `cargo run --bin producer`    | Sends N structured JSON events to the Event Hub  |
| `consumer` | `cargo run --bin consumer`    | Receives events from every partition concurrently |

---

## Prerequisites

### 1. Rust toolchain

Install Rust via [rustup](https://rustup.rs/):

```sh
# Windows (PowerShell)
winget install Rustlang.Rustup
# Or download the installer from https://rustup.rs/

# macOS / Linux
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
```

Verify the installation:

```sh
rustc --version    # e.g. rustc 1.82.0
cargo --version    # e.g. cargo 1.82.0
```

### 2. System dependencies (Linux only)

The Azure SDK uses OpenSSL for TLS. On Debian/Ubuntu:

```sh
sudo apt-get install -y pkg-config libssl-dev
```

On Fedora/RHEL:

```sh
sudo dnf install -y openssl-devel pkgconf-pkg-config
```

macOS and Windows do not require this step.

### 3. Azure CLI (for local development authentication)

```sh
# Windows
winget install Microsoft.AzureCLI

# macOS
brew install azure-cli

# Linux
curl -sL https://aka.ms/InstallAzureCLIDeb | sudo bash
```

Verify:

```sh
az --version
```

### 4. An Azure subscription

You need an active Azure subscription. A free account works:
https://azure.microsoft.com/free/

---

## Azure Setup

### Step 1 – Create a Resource Group (if needed)

```sh
az group create \
  --name my-resource-group \
  --location eastus
```

### Step 2 – Create an Event Hubs Namespace

```sh
az eventhubs namespace create \
  --resource-group my-resource-group \
  --name my-eventhubs-ns \
  --sku Standard \
  --location eastus
```

> **Note:** The Standard SKU is required to have more than one consumer group.
> The Basic SKU supports only the `$Default` consumer group.

### Step 3 – Create an Event Hub (topic)

```sh
az eventhubs eventhub create \
  --resource-group my-resource-group \
  --namespace-name my-eventhubs-ns \
  --name my-eventhub \
  --partition-count 4
```

> Record the `--partition-count` value; it must match `EVENTHUB_PARTITION_COUNT`
> in your `.env` file.

### Step 4 – Grant permissions

#### Option A – Service Principal (recommended for CI/CD)

```sh
# Create the service principal
az ad sp create-for-rbac \
  --name my-eventhub-sp \
  --role "Azure Event Hubs Data Owner" \
  --scopes /subscriptions/<SUBSCRIPTION_ID>/resourceGroups/my-resource-group/providers/Microsoft.EventHub/namespaces/my-eventhubs-ns

# The command prints:
# {
#   "appId":       "<AZURE_CLIENT_ID>",
#   "displayName": "my-eventhub-sp",
#   "password":    "<AZURE_CLIENT_SECRET>",
#   "tenant":      "<AZURE_TENANT_ID>"
# }
```

Copy those three values into your `.env` file (see below).

#### Option B – Azure CLI (easiest for local development)

```sh
az login

# Assign your own account the Data Owner role on the namespace
az role assignment create \
  --assignee $(az ad signed-in-user show --query id -o tsv) \
  --role "Azure Event Hubs Data Owner" \
  --scope /subscriptions/<SUBSCRIPTION_ID>/resourceGroups/my-resource-group/providers/Microsoft.EventHub/namespaces/my-eventhubs-ns
```

No extra environment variables are needed when using CLI auth.

---

## Project Setup

### 1. Clone / navigate to the project

```sh
cd rust/azure-event-hub
```

### 2. Create your `.env` file

```sh
# Windows
copy .env.example .env

# macOS / Linux
cp .env.example .env
```

### 3. Edit `.env` with your real values

Open `.env` in any text editor and fill in at minimum:

```dotenv
EVENTHUB_NAMESPACE=my-eventhubs-ns.servicebus.windows.net
EVENTHUB_NAME=my-eventhub

# Service principal credentials (Option A auth)
AZURE_TENANT_ID=xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
AZURE_CLIENT_ID=xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
AZURE_CLIENT_SECRET=your-very-secret-value
```

---

## Configuration (.env)

The table below lists every supported variable.

| Variable                   | Required | Default      | Description                                              |
|----------------------------|----------|--------------|----------------------------------------------------------|
| `EVENTHUB_NAMESPACE`       | **Yes**  | –            | Fully-qualified namespace host (`.servicebus.windows.net`) |
| `EVENTHUB_NAME`            | **Yes**  | –            | Event Hub (topic) name                                   |
| `AZURE_TENANT_ID`          | SP only  | –            | Azure AD tenant ID for service-principal auth            |
| `AZURE_CLIENT_ID`          | SP only  | –            | Service principal application (client) ID                |
| `AZURE_CLIENT_SECRET`      | SP only  | –            | Service principal client secret                          |
| `EVENTHUB_CONSUMER_GROUP`  | No       | `$Default`   | Consumer group name                                      |
| `EVENTHUB_PARTITION_COUNT` | No       | `4`          | Number of partitions on the hub                          |
| `PRODUCER_MESSAGE_COUNT`   | No       | `5`          | Events the producer sends per run                        |
| `CONSUMER_TIMEOUT_SECS`    | No       | `30`         | Idle seconds before a partition receiver exits           |
| `RUST_LOG`                 | No       | `info`       | Log level (`trace`, `debug`, `info`, `warn`, `error`)    |

> The `.env` file is loaded automatically at startup via the `dotenvy` crate.
> You may also export variables in your shell instead of using a file.

---

## Managing Dependencies

Cargo manages all dependencies automatically through `Cargo.toml`.

### Fetch / update dependencies

```sh
# Download all dependencies listed in Cargo.toml (done automatically on first build)
cargo fetch

# Check for outdated dependencies (requires cargo-outdated)
cargo install cargo-outdated
cargo outdated

# Update all compatible versions within the SemVer constraints in Cargo.toml
cargo update

# Add a new dependency
cargo add <crate-name>

# Remove a dependency (edit Cargo.toml manually, then run)
cargo build
```

### Key dependencies

| Crate                        | Version | Purpose                                               |
|------------------------------|---------|-------------------------------------------------------|
| `azure_messaging_eventhubs`  | 0.12    | Official Azure Event Hubs Rust SDK                    |
| `azure_identity`             | 0.33    | Azure credential providers (`DeveloperToolsCredential`, `ClientSecretCredential`, etc.) |
| `azure_core`                 | 0.33    | Azure SDK HTTP/auth primitives                        |
| `tokio`                      | 1       | Async runtime (full features)                         |
| `futures`                    | 0.3     | Stream combinators for the event receiver             |
| `dotenvy`                    | 0.15    | `.env` file loader                                    |
| `serde` / `serde_json`       | 1       | JSON serialisation of event payloads                  |
| `tracing` / `tracing-subscriber` | 0.1 / 0.3 | Structured logging                            |
| `anyhow`                     | 1       | Ergonomic error handling                              |
| `chrono`                     | 0.4     | UTC timestamps on event payloads                      |
| `uuid`                       | 1       | UUID v4 correlation IDs on each event                 |

### Lock file

`Cargo.lock` is committed to source control for binary crates (this project).
This guarantees reproducible builds across machines and CI pipelines.

---

## Running the Programs

### Build everything first (optional but validates the code compiles)

```sh
cargo build
```

For an optimised release build:

```sh
cargo build --release
```

### Run the Producer

Sends `PRODUCER_MESSAGE_COUNT` events (default: 5) to the configured Event Hub:

```sh
cargo run --bin producer
```

Expected output (with `RUST_LOG=info`):

```
[producer] Loaded environment from: /path/to/azure-event-hub/.env
INFO azure_event_hub::bin::producer: Azure Event Hub Producer starting namespace=my-eventhubs-ns.servicebus.windows.net eventhub=my-eventhub messages=5
INFO azure_event_hub::bin::producer: Opening ProducerClient…
INFO azure_event_hub::bin::producer: ProducerClient opened successfully
INFO azure_event_hub::bin::producer: Beginning to send events… total=5
INFO azure_event_hub::bin::producer: Event sent seq=1 id=... subject=sensor/reading/1
INFO azure_event_hub::bin::producer: Event sent seq=2 id=... subject=sensor/reading/2
...
INFO azure_event_hub::bin::producer: Producer finished – all events sent successfully sent=5 total=5
```

### Run the Consumer

Reads all events from every partition from the beginning, then exits after the
idle timeout (`CONSUMER_TIMEOUT_SECS`, default: 30 seconds):

```sh
cargo run --bin consumer
```

Expected output:

```
[consumer] Loaded environment from: /path/to/azure-event-hub/.env
INFO azure_event_hub::bin::consumer: Azure Event Hub Consumer starting namespace=... partitions=4 timeout_secs=30
INFO azure_event_hub::bin::consumer: ConsumerClient opened successfully
INFO azure_event_hub::bin::consumer: Opening receiver… partition=0
INFO azure_event_hub::bin::consumer: Event received [structured] partition=0 event_seq=1 subject=sensor/reading/1 body="Temperature reading #1: 20.50 °C"
...
INFO azure_event_hub::bin::consumer: No events received within timeout window – closing partition receiver partition=0 timeout_secs=30
INFO azure_event_hub::bin::consumer: Consumer finished – all events processed successfully received=5
```

### Run with debug logging

```sh
# Windows (PowerShell)
$env:RUST_LOG="debug"; cargo run --bin producer

# Windows (CMD)
set RUST_LOG=debug && cargo run --bin producer

# macOS / Linux
RUST_LOG=debug cargo run --bin producer
```

### Run release builds directly (after `cargo build --release`)

```sh
# Windows
.\target\release\producer.exe
.\target\release\consumer.exe

# macOS / Linux
./target/release/producer
./target/release/consumer
```

---

## Authentication Options

The project uses `DeveloperToolsCredential` by default, which tries the following
credential sources in order:

| Priority | Source                         | How to activate                                         |
|----------|--------------------------------|---------------------------------------------------------|
| 1        | Azure CLI                      | Run `az login` locally                                  |
| 2        | Azure Developer CLI            | Run `azd auth login` locally                            |

For **CI/CD or headless environments** without the Azure CLI, switch to
`ClientSecretCredential` by setting the three service-principal variables in `.env`:

```dotenv
AZURE_TENANT_ID=xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
AZURE_CLIENT_ID=xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
AZURE_CLIENT_SECRET=your-very-secret-value
```

Then, in both `src/bin/producer.rs` and `src/bin/consumer.rs`, replace the
credential construction block (step 4) with:

```rust
use azure_identity::ClientSecretCredential;

let credential: Arc<dyn azure_core::credentials::TokenCredential> =
    ClientSecretCredential::new(
        std::env::var("AZURE_TENANT_ID")?,
        std::env::var("AZURE_CLIENT_ID")?,
        std::env::var("AZURE_CLIENT_SECRET")?,
        None,
    )?;
```

For **local development** the two simplest approaches are:

**Azure CLI** (nothing to add to `.env`):
```sh
az login
```

**Service principal via `.env`** (works without any Azure tools at runtime):
```dotenv
AZURE_TENANT_ID=...
AZURE_CLIENT_ID=...
AZURE_CLIENT_SECRET=...
```

---

## Understanding the Code

### `src/lib.rs` – Shared library

| Symbol          | Description                                                       |
|-----------------|-------------------------------------------------------------------|
| `AppConfig`     | Loads and validates all config from environment / `.env`          |
| `EventMessage`  | Structured JSON payload with `id`, `subject`, `body`, `created_at`, `sequence` |
| `init_logging`  | Initialises `tracing_subscriber` with `RUST_LOG` filter           |

### `src/bin/producer.rs`

1. Loads `.env` via `dotenvy`
2. Builds `AppConfig` from environment
3. Creates `DeveloperToolsCredential` (Azure CLI → Azure Developer CLI chain) wrapped in `Arc`
4. Opens `ProducerClient` via `ProducerClient::builder().open(namespace, eventhub, credential)`
5. Loops, creating one `EventMessage` per iteration, serialises it to JSON bytes, and calls `producer.send_event(bytes, None)` — `Vec<u8>` is accepted directly because `EventData` implements `From<T: Into<Vec<u8>>>`
6. Logs a summary

### `src/bin/consumer.rs`

1. Loads `.env` via `dotenvy`
2. Builds `AppConfig` from environment
3. Creates `DeveloperToolsCredential` wrapped in `Arc`
4. Opens `ConsumerClient` via `ConsumerClient::builder().open(namespace, eventhub, credential)`
5. Wraps the client in `Arc<ConsumerClient>` and spawns one Tokio task per partition
6. Each task opens an `EventReceiver` with `StartLocation::Earliest` so it reads from the beginning of the partition
7. Each task polls `receiver.stream_events()` with a `tokio::time::timeout` wrapper to detect idle partitions
8. Events are decoded via `event.event_data().body()` (which lazily decodes the underlying AMQP message), then deserialised as `EventMessage`; raw bytes are logged as a fallback
9. All tasks complete, then a final summary is logged

---

## Troubleshooting

### `Required environment variable EVENTHUB_NAMESPACE is not set`

You either have not created the `.env` file or have not set the variable.

```sh
cp .env.example .env
# then edit .env
```

### `Failed to create DeveloperToolsCredential`

- Ensure the Azure CLI is installed and you have run `az login`, **or**
- Switch to `ClientSecretCredential` with the three `AZURE_*` variables set in `.env`.

### `Failed to open ProducerClient` / `Failed to open ConsumerClient`

Common causes:

| Symptom                        | Fix                                                                                  |
|--------------------------------|--------------------------------------------------------------------------------------|
| Namespace not found            | Verify `EVENTHUB_NAMESPACE` (must include `.servicebus.windows.net`)                 |
| Event Hub not found            | Verify `EVENTHUB_NAME` matches the hub created in Azure                              |
| 401 Unauthorized               | The credential does not have the **Azure Event Hubs Data Owner** (or Data Sender/Receiver) role on the namespace |
| Connection timeout             | Check network/firewall – AMQP uses port **5671** (TLS)                               |

### Consumer receives 0 events

- The consumer reads from `StartLocation::Earliest`, so it should pick up events
  sent before it started. If you still see 0 events, verify the producer ran
  successfully and check the Event Hub's **Metrics** blade in the Azure Portal.
- Make sure `EVENTHUB_PARTITION_COUNT` matches the actual number of partitions
  on the hub (default 4).

### Compilation errors on Linux (`openssl-sys` / `pkg-config`)

The Azure SDK's TLS layer requires OpenSSL development headers and `pkg-config`.
Install them before running `cargo build`:

```sh
# Debian / Ubuntu
sudo apt-get install -y pkg-config libssl-dev

# Fedora / RHEL
sudo dnf install -y openssl-devel pkgconf-pkg-config
```

### Compilation errors about edition

The project uses `edition = "2021"`. If you see edition-related errors, ensure
your Rust toolchain is at least **1.56**:

```sh
rustup update stable
```

### Enable verbose SDK logging

```dotenv
RUST_LOG=azure_messaging_eventhubs=debug,azure_core=debug,info
```
```

