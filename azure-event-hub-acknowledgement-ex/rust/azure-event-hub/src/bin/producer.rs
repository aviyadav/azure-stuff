//! # Azure Event Hub – Producer
//!
//! Sends a configurable number of structured JSON events to an Azure Event Hub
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
//! cargo run --bin producer
//! ```

use anyhow::{Context, Result};
use azure_identity::DeveloperToolsCredential;
use azure_messaging_eventhubs::ProducerClient;
use std::sync::Arc;
use tracing::{error, info, warn};

// Pull in the shared library that lives in src/lib.rs
use azure_event_hub::{init_logging, AppConfig, EventMessage};

#[tokio::main]
async fn main() -> Result<()> {
    // ── 1. Load .env file (silently ignored if absent) ──────────────────────
    match dotenvy::dotenv() {
        Ok(path) => {
            // We can't log yet; print to stderr so it shows before tracing init.
            eprintln!("[producer] Loaded environment from: {}", path.display());
        }
        Err(dotenvy::Error::Io(_)) => {
            eprintln!("[producer] No .env file found – using existing environment variables.");
        }
        Err(e) => {
            eprintln!("[producer] Warning: .env parse error: {e}");
        }
    }

    // ── 2. Load application config ───────────────────────────────────────────
    let config = AppConfig::from_env().context("Failed to load application configuration")?;

    // ── 3. Initialise structured logging ────────────────────────────────────
    init_logging(&config.log_level);

    info!(
        namespace = %config.eventhub_host(),
        eventhub  = %config.eventhub_name,
        messages  = config.producer_message_count,
        "Azure Event Hub Producer starting"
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

    // ── 5. Open the ProducerClient ───────────────────────────────────────────
    info!(host = %config.eventhub_host(), "Opening ProducerClient…");

    let producer = ProducerClient::builder()
        .open(
            config.eventhub_host().as_str(),
            config.eventhub_name.as_str(),
            credential,
        )
        .await
        .context("Failed to open ProducerClient")?;

    info!("ProducerClient opened successfully");

    // ── 6. Send events ───────────────────────────────────────────────────────
    let total = config.producer_message_count;
    let mut sent_count: u32 = 0;
    let mut error_count: u32 = 0;

    info!(total, "Beginning to send events…");

    // Strategy: send one event per iteration so that each event has its own
    // correlation ID and subject. For high-throughput scenarios, prefer
    // `create_batch` + `send_batch` to amortise round-trip overhead.
    for seq in 1..=total {
        let msg = EventMessage::new(
            format!("sensor/reading/{seq}"),
            format!(
                "Temperature reading #{seq}: {:.2} °C",
                20.0 + (seq as f64) * 0.5
            ),
            seq,
        );

        let payload: Vec<u8> = match msg.to_json_bytes() {
            Ok(b) => b,
            Err(e) => {
                error!(seq, error = %e, "Failed to serialise message – skipping");
                error_count += 1;
                continue;
            }
        };

        // `Vec<u8>` implements `Into<EventData>` via the `From<T: Into<Vec<u8>>>`
        // blanket impl on `EventData`, so we can pass it directly.
        match producer.send_event(payload, None).await {
            Ok(_) => {
                sent_count += 1;
                info!(
                    seq,
                    id      = %msg.id,
                    subject = %msg.subject,
                    "Event sent"
                );
            }
            Err(e) => {
                error_count += 1;
                error!(seq, error = %e, "Failed to send event");
                // Continue attempting remaining messages rather than aborting.
            }
        }
    }

    // ── 7. Summary ───────────────────────────────────────────────────────────
    if error_count > 0 {
        warn!(
            sent = sent_count,
            errors = error_count,
            total,
            "Producer finished with errors"
        );
    } else {
        info!(
            sent = sent_count,
            total, "Producer finished – all events sent successfully"
        );
    }

    Ok(())
}
