//! Coordinator service for load balancing burn-remote workers.
//!
//! This example demonstrates how to set up a coordinator service that manages
//! multiple burn-remote workers and routes client connections using a
//! least-connections algorithm.
//!
//! # Usage
//!
//! ```bash
//! # Start the coordinator
//! cargo run --example coordinator --features server
//!
//! # In another terminal, start a burn-remote worker
//! cargo run --example remote_server --features server -- --port 3000
//!
//! # Register the worker (or use the worker_registration example)
//! curl -X POST http://localhost:8080/workers/register \
//!   -H "Content-Type: application/json" \
//!   -d '{"address": "ws://localhost:3000", "capacity": 10}'
//!
//! # Get an assigned worker
//! curl http://localhost:8080/workers/assign
//! ```

use axum::{
    Router,
    extract::{Path, State},
    http::StatusCode,
    response::Json,
    routing::{get, post},
};
use log::{info, warn};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::RwLock;
use tokio::time::interval;

#[derive(Debug, Clone, Serialize)]
pub struct WorkerInfo {
    pub id: String,
    pub address: String,       // e.g., "ws://192.168.1.10:3000"
    pub capacity: u32,         // Max concurrent sessions
    pub current_sessions: u32, // Current active sessions
    #[serde(skip)]
    pub last_heartbeat: Instant,
    pub healthy: bool,
    pub metadata: HashMap<String, String>, // e.g., GPU type, model versions
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegisterWorkerRequest {
    pub address: String,
    pub capacity: u32,
    #[serde(default)]
    pub metadata: HashMap<String, String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct AssignWorkerResponse {
    pub worker_address: String,
    pub worker_id: String,
}

#[derive(Debug, Serialize)]
pub struct WorkerStatusResponse {
    pub workers: Vec<WorkerInfo>,
}

#[derive(Clone)]
pub struct CoordinatorState {
    workers: Arc<RwLock<HashMap<String, WorkerInfo>>>,
    heartbeat_timeout: Duration,
}

impl CoordinatorState {
    pub fn new(heartbeat_timeout: Duration) -> Self {
        Self {
            workers: Arc::new(RwLock::new(HashMap::new())),
            heartbeat_timeout,
        }
    }

    /// Register or update a worker
    pub async fn register_worker(&self, worker_id: String, info: WorkerInfo) {
        let mut workers = self.workers.write().await;
        info!("Registering worker: {} at {}", worker_id, info.address);
        workers.insert(worker_id, info);
    }

    /// Update worker heartbeat
    pub async fn update_heartbeat(&self, worker_id: &str) -> bool {
        let mut workers = self.workers.write().await;
        if let Some(worker) = workers.get_mut(worker_id) {
            worker.last_heartbeat = Instant::now();
            worker.healthy = true;
            true
        } else {
            false
        }
    }

    /// Increment session count for a worker
    pub async fn increment_sessions(&self, worker_id: &str) -> bool {
        let mut workers = self.workers.write().await;
        if let Some(worker) = workers.get_mut(worker_id) {
            if worker.current_sessions < worker.capacity {
                worker.current_sessions += 1;
                true
            } else {
                false
            }
        } else {
            false
        }
    }

    /// Decrement session count for a worker
    pub async fn decrement_sessions(&self, worker_id: &str) {
        let mut workers = self.workers.write().await;
        if let Some(worker) = workers.get_mut(worker_id) {
            worker.current_sessions = worker.current_sessions.saturating_sub(1);
        }
    }

    /// Select the best available worker using least-connections algorithm
    pub async fn select_worker(&self) -> Option<(String, String)> {
        let workers = self.workers.read().await;

        workers
            .iter()
            .filter(|(_, worker)| worker.healthy && worker.current_sessions < worker.capacity)
            .min_by_key(|(_, worker)| worker.current_sessions)
            .map(|(id, worker)| (id.clone(), worker.address.clone()))
    }

    /// Get all workers (for status endpoint)
    pub async fn get_all_workers(&self) -> Vec<WorkerInfo> {
        let workers = self.workers.read().await;
        workers.values().cloned().collect()
    }

    /// Mark unhealthy workers based on heartbeat timeout
    pub async fn check_worker_health(&self) {
        let mut workers = self.workers.write().await;
        let now = Instant::now();

        for worker in workers.values_mut() {
            if now.duration_since(worker.last_heartbeat) > self.heartbeat_timeout {
                if worker.healthy {
                    warn!(
                        "Worker {} marked as unhealthy (heartbeat timeout)",
                        worker.id
                    );
                }
                worker.healthy = false;
            }
        }
    }

    /// Remove a worker
    pub async fn remove_worker(&self, worker_id: &str) {
        let mut workers = self.workers.write().await;
        if workers.remove(worker_id).is_some() {
            info!("Removed worker: {}", worker_id);
        }
    }
}

// Axum handlers

/// Register a new worker or update existing one
async fn register_worker(
    State(state): State<CoordinatorState>,
    Json(payload): Json<RegisterWorkerRequest>,
) -> Result<Json<WorkerInfo>, StatusCode> {
    // Generate worker ID from address or use a UUID
    let worker_id = format!(
        "worker-{}",
        payload.address.replace("://", "-").replace(":", "-")
    );

    let worker_info = WorkerInfo {
        id: worker_id.clone(),
        address: payload.address,
        capacity: payload.capacity,
        current_sessions: 0,
        last_heartbeat: Instant::now(),
        healthy: true,
        metadata: payload.metadata,
    };

    state
        .register_worker(worker_id.clone(), worker_info.clone())
        .await;

    Ok(Json(worker_info))
}

/// Heartbeat endpoint for workers to ping
async fn heartbeat(
    State(state): State<CoordinatorState>,
    Path(worker_id): Path<String>,
) -> Result<StatusCode, StatusCode> {
    if state.update_heartbeat(&worker_id).await {
        Ok(StatusCode::OK)
    } else {
        Err(StatusCode::NOT_FOUND)
    }
}

/// Assign a worker to a client (least-connections algorithm)
async fn assign_worker(
    State(state): State<CoordinatorState>,
) -> Result<Json<AssignWorkerResponse>, StatusCode> {
    match state.select_worker().await {
        Some((worker_id, address)) => {
            // Increment session count
            if state.increment_sessions(&worker_id).await {
                Ok(Json(AssignWorkerResponse {
                    worker_address: address,
                    worker_id,
                }))
            } else {
                // Worker became full between selection and increment
                Err(StatusCode::SERVICE_UNAVAILABLE)
            }
        }
        None => Err(StatusCode::SERVICE_UNAVAILABLE),
    }
}

/// Release a worker session (call when client disconnects)
async fn release_worker(
    State(state): State<CoordinatorState>,
    Path(worker_id): Path<String>,
) -> StatusCode {
    state.decrement_sessions(&worker_id).await;
    StatusCode::OK
}

/// Get status of all workers
async fn worker_status(State(state): State<CoordinatorState>) -> Json<WorkerStatusResponse> {
    let workers = state.get_all_workers().await;
    Json(WorkerStatusResponse { workers })
}

/// Health check endpoint
async fn health_check() -> StatusCode {
    StatusCode::OK
}

#[tokio::main]
async fn main() {
    // Initialize tracing
    tracing_subscriber::fmt::init();

    let heartbeat_timeout = Duration::from_secs(30);
    let state = CoordinatorState::new(heartbeat_timeout);

    // Spawn background task to check worker health
    let health_check_state = state.clone();
    tokio::spawn(async move {
        let mut interval = interval(Duration::from_secs(10));
        loop {
            interval.tick().await;
            health_check_state.check_worker_health().await;
        }
    });

    let app = Router::new()
        .route("/health", get(health_check))
        .route("/workers/assign", get(assign_worker))
        .route("/workers/register", post(register_worker))
        .route("/workers/{id}/heartbeat", post(heartbeat))
        .route("/workers/{id}/release", post(release_worker))
        .route("/workers/status", get(worker_status))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind("0.0.0.0:8080").await.unwrap();

    info!("Coordinator service listening on http://0.0.0.0:8080");
    info!("Endpoints:");
    info!("  GET  /health - Health check");
    info!("  GET  /workers/assign - Get an available worker");
    info!("  POST /workers/register - Register a new worker");
    info!("  POST /workers/:id/heartbeat - Send heartbeat");
    info!("  POST /workers/:id/release - Release a session");
    info!("  GET  /workers/status - Get status of all workers");

    axum::serve(listener, app).await.unwrap();
}
