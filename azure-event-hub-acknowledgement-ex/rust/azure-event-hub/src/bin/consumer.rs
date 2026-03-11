//! # Azure Event Hub – Consumer
//!
//! Receives structured JSON events from every partition of an Azure Event Hub
//! topic using the official `azure_messaging_eventhubs` Rust SDK.
//!
//! ## Authentication
//!
//! Authentication is handled by `azure_identity::DeveloperToolsCredential`, which
//! tries the following credential chain automatically (in order):
//!
//!  1. Azure CLI  (`az login`)
//!  2. Azure Developer CLI  (`azd auth login`)
//!
//! For service-principal authentication (CI/CD or environments without the
//! Azure CLI), set the three `AZURE_*` environment variables and use
//! `ClientSecretCredential` instead (see comment in step 4 below).
//!
//! ## Usage
//!
//! ```text
//! cargo run --bin consumer
//! ```
//!
//! The consumer opens one `EventReceiver` per partition, collects events from
//! each partition concurrently, and exits when the configurable
//! `CONSUMER_TIMEOUT_SECS` deadline is reached with no new events arriving on
//! any partition.

use anyhow::{Context, Result};
use azure_identity::DeveloperToolsCredential;
use azure_messaging_eventhubs::{
    ConsumerClient, OpenReceiverOptions, StartLocation, StartPosition,
};
use futures::stream::StreamExt;
use std::sync::{
    atomic::{AtomicU32, Ordering},
    Arc,
};
use tokio::time::{timeout, Duration};
use tracing::{error, info, warn};

use azure_event_hub::{init_logging, AppConfig, EventMessage};

#[tokio::main]
async fn main() -> Result<()> {
    // ── 1. Load .env file (silently ignored if absent) ──────────────────────
    match dotenvy::dotenv() {
        Ok(path) => {
            eprintln!("[consumer] Loaded environment from: {}", path.display());
        }
        Err(dotenvy::Error::Io(_)) => {
            eprintln!("[consumer] No .env file found – using existing environment variables.");
        }
        Err(e) => {
            eprintln!("[consumer] Warning: .env parse error: {e}");
        }
    }

    // ── 2. Load application config ───────────────────────────────────────────
    let config = AppConfig::from_env().context("Failed to load application configuration")?;

    // ── 3. Initialise structured logging ────────────────────────────────────
    init_logging(&config.log_level);

    info!(
        namespace      = %config.eventhub_host(),
        eventhub       = %config.eventhub_name,
        consumer_group = %config.consumer_group,
        partitions     = config.partition_count,
        timeout_secs   = config.consumer_timeout_secs,
        "Azure Event Hub Consumer starting"
    );

    // ── 4. Build Azure credential ────────────────────────────────────────────
    //
    // DeveloperToolsCredential tries Azure CLI then Azure Developer CLI.
    // For service-principal auth instead, use:
    //
    //   use azure_identity::ClientSecretCredential;
    //   let credential: Arc<dyn azure_core::credentials::TokenCredential> =
    //       ClientSecretCredential::new(
    //           tenant_id,
    //           client_id,
    //           client_secret,
    //           None,
    //       )?;
    //
    let credential: Arc<dyn azure_core::credentials::TokenCredential> =
        DeveloperToolsCredential::new(None).context("Failed to create DeveloperToolsCredential")?;

    // ── 5. Open the ConsumerClient ───────────────────────────────────────────
    info!(host = %config.eventhub_host(), "Opening ConsumerClient…");

    let consumer = ConsumerClient::builder()
        .open(
            config.eventhub_host().as_str(),
            config.eventhub_name.clone(),
            credential,
        )
        .await
        .context("Failed to open ConsumerClient")?;

    info!("ConsumerClient opened successfully");

    // ── 6. Receive events from all partitions concurrently ───────────────────
    //
    // We spawn one Tokio task per partition.  Each task reads from the
    // beginning of its partition (`StartLocation::Earliest`) so that events
    // already in the hub at the time the consumer starts are not missed.
    //
    // A shared atomic counter tracks the total number of received events so
    // we can print a meaningful summary at the end.

    let total_received = Arc::new(AtomicU32::new(0));
    let total_errors = Arc::new(AtomicU32::new(0));

    // Wrap the client in an Arc so it can be shared across tasks.
    let consumer = Arc::new(consumer);

    let mut join_handles = Vec::new();

    for partition_index in 0..config.partition_count {
        let partition_id = partition_index.to_string();
        let consumer_clone = Arc::clone(&consumer);
        let received_clone = Arc::clone(&total_received);
        let errors_clone = Arc::clone(&total_errors);
        let timeout_secs = config.consumer_timeout_secs;
        let consumer_group = config.consumer_group.clone();

        let handle = tokio::spawn(async move {
            consume_partition(
                consumer_clone,
                partition_id,
                consumer_group,
                timeout_secs,
                received_clone,
                errors_clone,
            )
            .await
        });

        join_handles.push(handle);
    }

    // Wait for all partition tasks to complete.
    for handle in join_handles {
        if let Err(join_err) = handle.await {
            error!(error = %join_err, "Partition consumer task panicked");
        }
    }

    // ── 7. Summary ───────────────────────────────────────────────────────────
    let received = total_received.load(Ordering::SeqCst);
    let errors = total_errors.load(Ordering::SeqCst);

    if errors > 0 {
        warn!(
            received,
            errors, "Consumer finished – some events could not be processed"
        );
    } else {
        info!(
            received,
            "Consumer finished – all events processed successfully"
        );
    }

    Ok(())
}

// ─────────────────────────────────────────────────────────────────────────────
// Per-partition receive loop
// ─────────────────────────────────────────────────────────────────────────────

/// Opens an `EventReceiver` on a single partition and drains events until the
/// idle timeout fires.
async fn consume_partition(
    consumer: Arc<ConsumerClient>,
    partition_id: String,
    _consumer_group: String,
    timeout_secs: u64,
    total_received: Arc<AtomicU32>,
    total_errors: Arc<AtomicU32>,
) {
    info!(partition = %partition_id, "Opening receiver…");

    // Open the receiver starting from the earliest available event so that
    // events already stored in the partition are not skipped.
    let receiver = match consumer
        .open_receiver_on_partition(
            partition_id.clone(),
            Some(OpenReceiverOptions {
                start_position: Some(StartPosition {
                    location: StartLocation::Earliest,
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .await
    {
        Ok(r) => r,
        Err(e) => {
            error!(partition = %partition_id, error = %e, "Failed to open receiver");
            total_errors.fetch_add(1, Ordering::SeqCst);
            return;
        }
    };

    info!(partition = %partition_id, "Receiver opened – waiting for events");

    let mut event_stream = receiver.stream_events();
    let idle_duration = Duration::from_secs(timeout_secs);
    let mut local_count: u32 = 0;
    let mut local_errors: u32 = 0;

    loop {
        // Apply a per-event idle timeout.  When no new event arrives within
        // `idle_duration`, assume the partition is quiet and exit the loop.
        match timeout(idle_duration, event_stream.next()).await {
            // Timed out waiting for the next event
            Err(_elapsed) => {
                info!(
                    partition = %partition_id,
                    timeout_secs,
                    "No events received within timeout window – closing partition receiver"
                );
                break;
            }

            // Stream ended (server closed the connection)
            Ok(None) => {
                info!(
                    partition = %partition_id,
                    "Event stream ended for partition"
                );
                break;
            }

            // Received an event successfully
            Ok(Some(Ok(event))) => {
                local_count += 1;
                total_received.fetch_add(1, Ordering::SeqCst);

                // `ReceivedEventData` exposes body bytes via `.event_data().body()`.
                // `event_data()` lazily decodes the underlying AMQP message into an
                // `EventData` struct; `.body()` then returns `Option<&[u8]>`.
                let body_bytes: &[u8] = event.event_data().body().unwrap_or_default();

                match EventMessage::from_json_bytes(body_bytes) {
                    Ok(msg) => {
                        info!(
                            partition  = %partition_id,
                            event_seq  = msg.sequence,
                            event_id   = %msg.id,
                            subject    = %msg.subject,
                            body       = %msg.body,
                            created_at = %msg.created_at,
                            "Event received [structured]"
                        );
                    }
                    Err(_) => {
                        // Fallback: log as raw UTF-8 string
                        let raw = String::from_utf8_lossy(body_bytes);
                        info!(
                            partition = %partition_id,
                            body      = %raw,
                            "Event received [raw]"
                        );
                    }
                }
            }

            // SDK returned an error for this event
            Ok(Some(Err(e))) => {
                local_errors += 1;
                total_errors.fetch_add(1, Ordering::SeqCst);
                error!(
                    partition = %partition_id,
                    error     = %e,
                    "Error receiving event"
                );
            }
        }
    }

    info!(
        partition = %partition_id,
        received  = local_count,
        errors    = local_errors,
        "Partition consumer done"
    );
}
