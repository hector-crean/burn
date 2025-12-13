//! Example client that uses the coordinator to get a worker and perform inference.
//!
//! This example demonstrates how a client application can:
//! 1. Request a worker from the coordinator
//! 2. Connect to the assigned worker using burn-remote
//! 3. Perform inference operations
//!
//! # Usage
//!
//! ```bash
//! # Start the coordinator
//! cargo run --example coordinator --features server
//!
//! # Start and register workers (see worker_registration example)
//!
//! # Run the client
//! cargo run --example coordinator_client --features client
//! ```

#[cfg(feature = "client")]
use burn_remote::RemoteDevice;
use log::{error, info};
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
struct AssignWorkerResponse {
    worker_address: String,
    worker_id: String,
}

/// Get an available worker from the coordinator
async fn get_worker_from_coordinator(
    coordinator_url: &str,
) -> Result<(String, String), Box<dyn std::error::Error>> {
    let client = reqwest::Client::new();

    info!("Requesting worker from coordinator at {}", coordinator_url);

    let response = client
        .get(&format!("{}/workers/assign", coordinator_url))
        .send()
        .await?;

    if response.status().is_success() {
        let assign: AssignWorkerResponse = response.json().await?;
        info!(
            "Assigned worker: {} at {}",
            assign.worker_id, assign.worker_address
        );
        Ok((assign.worker_id, assign.worker_address))
    } else {
        Err(format!("No available workers (status: {})", response.status()).into())
    }
}

/// Release a worker session (call when done)
async fn release_worker(coordinator_url: &str, worker_id: &str) {
    let client = reqwest::Client::new();
    let _ = client
        .post(&format!(
            "{}/workers/{}/release",
            coordinator_url, worker_id
        ))
        .send()
        .await;
    info!("Released worker: {}", worker_id);
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();

    let coordinator_url =
        std::env::var("COORDINATOR_URL").unwrap_or_else(|_| "http://localhost:8080".to_string());

    // Get an available worker from coordinator
    let (worker_id, worker_address) = match get_worker_from_coordinator(&coordinator_url).await {
        Ok((id, addr)) => (id, addr),
        Err(e) => {
            error!("Failed to get worker: {}", e);
            return Err(e);
        }
    };

    // Create RemoteDevice with the assigned worker address
    #[cfg(feature = "client")]
    {
        let _device = RemoteDevice::new(&worker_address);
        info!("Created RemoteDevice for worker: {}", worker_address);

        // Here you would use the device with your burn-remote backend
        // Example:
        // use burn_remote::RemoteBackend;
        // let backend = RemoteBackend::new(device);
        // ... perform inference operations ...

        info!(
            "Example: Device created successfully. In a real application, you would now use this device with burn-remote to perform inference."
        );
    }

    #[cfg(not(feature = "client"))]
    {
        info!("Client feature not enabled. Enable it with --features client");
    }

    // Release the worker when done
    release_worker(&coordinator_url, &worker_id).await;

    Ok(())
}
