//! # azure-event-hub shared library
//!
//! Shared configuration loading, data models, and credential helpers
//! used by both the producer and consumer binaries.

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::env;
use uuid::Uuid;

// ─────────────────────────────────────────────────────────────────────────────
// Configuration
// ─────────────────────────────────────────────────────────────────────────────

/// All configuration values read from the `.env` file (or environment).
#[derive(Debug, Clone)]
pub struct AppConfig {
    /// e.g. `my-namespace.servicebus.windows.net`
    pub eventhub_namespace: String,

    /// The Event Hub (topic) name, e.g. `my-eventhub`
    pub eventhub_name: String,

    /// Consumer group name (defaults to `$Default`)
    pub consumer_group: String,

    /// Number of partitions to consume from (0-based, reads partition IDs "0".."n-1")
    pub partition_count: u32,

    /// How many events the producer sends in a single run
    pub producer_message_count: u32,

    /// Maximum seconds the consumer waits for new events before exiting
    pub consumer_timeout_secs: u64,

    /// Log level filter string, e.g. `info`, `debug`, `azure_messaging_eventhubs=warn,info`
    pub log_level: String,
}

impl AppConfig {
    /// Load configuration from environment variables.
    ///
    /// Call `dotenvy::dotenv()` *before* this to pick up `.env` values.
    pub fn from_env() -> Result<Self> {
        Ok(Self {
            eventhub_namespace: required_env("EVENTHUB_NAMESPACE")?,
            eventhub_name: required_env("EVENTHUB_NAME")?,
            consumer_group: env::var("EVENTHUB_CONSUMER_GROUP")
                .unwrap_or_else(|_| "$Default".to_string()),
            partition_count: env::var("EVENTHUB_PARTITION_COUNT")
                .unwrap_or_else(|_| "4".to_string())
                .parse::<u32>()
                .context("EVENTHUB_PARTITION_COUNT must be a positive integer")?,
            producer_message_count: env::var("PRODUCER_MESSAGE_COUNT")
                .unwrap_or_else(|_| "5".to_string())
                .parse::<u32>()
                .context("PRODUCER_MESSAGE_COUNT must be a positive integer")?,
            consumer_timeout_secs: env::var("CONSUMER_TIMEOUT_SECS")
                .unwrap_or_else(|_| "30".to_string())
                .parse::<u64>()
                .context("CONSUMER_TIMEOUT_SECS must be a positive integer")?,
            log_level: env::var("RUST_LOG").unwrap_or_else(|_| "info".to_string()),
        })
    }

    /// The full AMQP host, as required by the Azure SDK:
    /// `<namespace>.servicebus.windows.net`
    ///
    /// If the caller already supplied the full host (contains a dot) the
    /// value is returned unchanged; otherwise `.servicebus.windows.net` is
    /// appended.
    pub fn eventhub_host(&self) -> String {
        if self.eventhub_namespace.contains('.') {
            self.eventhub_namespace.clone()
        } else {
            format!("{}.servicebus.windows.net", self.eventhub_namespace)
        }
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Domain model
// ─────────────────────────────────────────────────────────────────────────────

/// A structured event payload sent to / received from Azure Event Hub.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventMessage {
    /// Unique identifier for this event
    pub id: String,

    /// Human-readable subject / topic of the event
    pub subject: String,

    /// Arbitrary string payload
    pub body: String,

    /// UTC timestamp when the event was created by the producer
    pub created_at: DateTime<Utc>,

    /// Sequence number assigned by the producer (1-based)
    pub sequence: u32,

    /// Optional metadata key-value pairs
    #[serde(default)]
    pub metadata: std::collections::HashMap<String, String>,
}

impl EventMessage {
    /// Create a new `EventMessage` with a generated UUID and current timestamp.
    pub fn new(subject: impl Into<String>, body: impl Into<String>, sequence: u32) -> Self {
        Self {
            id: Uuid::new_v4().to_string(),
            subject: subject.into(),
            body: body.into(),
            created_at: Utc::now(),
            sequence,
            metadata: std::collections::HashMap::new(),
        }
    }

    /// Serialize the message to a compact JSON byte vector.
    pub fn to_json_bytes(&self) -> Result<Vec<u8>> {
        serde_json::to_vec(self).context("Failed to serialize EventMessage to JSON")
    }

    /// Deserialize an `EventMessage` from a JSON byte slice.
    pub fn from_json_bytes(bytes: &[u8]) -> Result<Self> {
        serde_json::from_slice(bytes).context("Failed to deserialize EventMessage from JSON")
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Logging initialisation
// ─────────────────────────────────────────────────────────────────────────────

/// Initialise `tracing_subscriber` using the `RUST_LOG` environment variable
/// (or the supplied `log_level` fallback).
///
/// Should be called once, at program startup.
pub fn init_logging(log_level: &str) {
    // RUST_LOG takes precedence; fall back to the config value.
    if env::var("RUST_LOG").is_err() {
        // Safety: single-threaded startup, no race condition.
        unsafe {
            env::set_var("RUST_LOG", log_level);
        }
    }

    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_target(true)
        .with_thread_ids(false)
        .with_file(false)
        .init();
}

// ─────────────────────────────────────────────────────────────────────────────
// Helpers
// ─────────────────────────────────────────────────────────────────────────────

/// Read a required environment variable, returning a descriptive error when absent.
fn required_env(key: &str) -> Result<String> {
    env::var(key).with_context(|| format!("Required environment variable `{key}` is not set"))
}
