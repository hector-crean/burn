//! Worker registration client for burn-remote coordinator.
//!
//! This example demonstrates how to register a burn-remote worker with
//! the coordinator service and send periodic heartbeats.
//!
//! # Usage
//!
//! ```bash
//! # Start the coordinator first
//! cargo run --example coordinator --features server
//!
//! # Start a burn-remote worker
//! cargo run --example remote_server --features server -- --port 3000
//!
//! # Register the worker with the coordinator
//! cargo run --example worker_registration --features server -- \
//!   --coordinator-url http://localhost:8080 \
//!   --worker-address ws://localhost:3000 \
//!   --capacity 10
//! ```

use clap::Parser;
use log::{error, info};
use serde_json::json;
use std::time::Duration;
use tokio::time::interval;

#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    /// Coordinator service URL
    #[arg(long, default_value = "http://localhost:8080")]
    coordinator_url: String,

    /// Worker WebSocket address
    #[arg(long, default_value = "ws://localhost:3000")]
    worker_address: String,

    /// Maximum concurrent sessions capacity
    #[arg(long, default_value = "10")]
    capacity: u32,

    /// Heartbeat interval in seconds
    #[arg(long, default_value = "5")]
    heartbeat_interval: u64,

    /// Additional metadata as JSON
    #[arg(long)]
    metadata: Option<String>,
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();

    let args = Args::parse();

    let client = reqwest::Client::new();

    // Parse metadata if provided
    let mut metadata = std::collections::HashMap::new();
    if let Some(meta_str) = args.metadata {
        if let Ok(parsed) = serde_json::from_str::<serde_json::Value>(&meta_str) {
            if let Some(obj) = parsed.as_object() {
                for (k, v) in obj {
                    if let Some(s) = v.as_str() {
                        metadata.insert(k.clone(), s.to_string());
                    }
                }
            }
        }
    }

    // Register worker
    let register_payload = json!({
        "address": args.worker_address,
        "capacity": args.capacity,
        "metadata": metadata
    });

    info!(
        "Registering worker at {} with coordinator {}",
        args.worker_address, args.coordinator_url
    );

    let response = match client
        .post(&format!("{}/workers/register", args.coordinator_url))
        .json(&register_payload)
        .send()
        .await
    {
        Ok(resp) => resp,
        Err(e) => {
            error!("Failed to connect to coordinator: {}", e);
            return;
        }
    };

    if response.status().is_success() {
        let worker_info: serde_json::Value = match response.json().await {
            Ok(info) => info,
            Err(e) => {
                error!("Failed to parse response: {}", e);
                return;
            }
        };
        let worker_id = worker_info["id"].as_str().unwrap();
        info!("Successfully registered worker: {}", worker_id);

        // Send periodic heartbeats
        let mut interval = interval(Duration::from_secs(args.heartbeat_interval));
        loop {
            interval.tick().await;

            let heartbeat_url = format!("{}/workers/{}/heartbeat", args.coordinator_url, worker_id);
            match client.post(&heartbeat_url).send().await {
                Ok(resp) => {
                    if resp.status().is_success() {
                        info!("Heartbeat sent successfully");
                    } else {
                        error!("Heartbeat failed with status: {}", resp.status());
                    }
                }
                Err(e) => {
                    error!("Failed to send heartbeat: {}", e);
                }
            }
        }
    } else {
        error!("Failed to register worker: {:?}", response.status());
        if let Ok(text) = response.text().await {
            error!("Response: {}", text);
        }
    }
}
