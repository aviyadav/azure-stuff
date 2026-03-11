// src/main.rs
// This file exists only to satisfy Cargo's default binary detection.
// The actual binaries are in src/bin/producer.rs and src/bin/consumer.rs.
// This project is structured as a library + binaries workspace.

fn main() {
    eprintln!("Please run one of the project binaries:");
    eprintln!("  cargo run --bin producer   # Send messages to Azure Event Hub");
    eprintln!("  cargo run --bin consumer   # Receive messages from Azure Event Hub");
}
