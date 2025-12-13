# burn-remote

Backend router decorator over the network. Enables distributed inference by allowing clients to connect to remote burn servers via WebSocket.

## Features

- **Client/Server Architecture**: Clients connect to servers via WebSocket for real-time inference
- **Session Management**: Each client gets its own session with isolated state
- **Stream-based Parallelism**: Multiple streams per session for parallel execution
- **Server-to-Server Transfers**: Efficient tensor transfers between servers without client involvement

## Building

If you encounter build errors related to `tracel-mlir-rs-macros` when building the entire workspace, you can build just the burn-remote package:

```bash
# Build just burn-remote (avoids workspace-wide tracel dependencies)
cargo build --package burn-remote --example coordinator --features server
cargo run --package burn-remote --example coordinator --features server
```

## Examples

### Coordinator Service (Load Balancing)

The coordinator examples demonstrate how to set up a load balancing system for multiple burn-remote workers:

#### 1. Coordinator Service

The coordinator manages multiple burn-remote workers and routes client connections using a least-connections algorithm.

```bash
# Start the coordinator
cargo run --example coordinator --features server
```

The coordinator exposes the following endpoints:
- `GET /health` - Health check
- `GET /workers/assign` - Get an available worker
- `POST /workers/register` - Register a new worker
- `POST /workers/:id/heartbeat` - Send heartbeat
- `POST /workers/:id/release` - Release a session
- `GET /workers/status` - Get status of all workers

#### 2. Worker Registration

Register a burn-remote worker with the coordinator and send periodic heartbeats.

```bash
# Start a burn-remote worker first (see remote_server example)
# Then register it:
cargo run --example worker_registration --features server -- \
  --coordinator-url http://localhost:8080 \
  --worker-address ws://localhost:3000 \
  --capacity 10
```

#### 3. Coordinator Client

Example client that requests a worker from the coordinator and performs inference.

```bash
cargo run --example coordinator_client --features client
```

## Architecture

### Multiple Clients

Multiple clients can connect to the same server. Each client:
- Gets a unique `SessionId`
- Has its own `Runner<B>` (cloned from base runner)
- Can create multiple streams for parallel execution

### Parallel Execution

Work is executed in parallel at multiple levels:
- **Between different clients (sessions)**: Each session has its own runner
- **Within a single client (multiple streams)**: Different streams can process tasks in parallel
- **Within a single stream**: Tasks are processed sequentially to maintain operation ordering

### Load Balancing

For production deployments with multiple workers, use the coordinator service:
1. Start multiple burn-remote servers (one per GPU/node)
2. Register each server with the coordinator
3. Clients request workers from the coordinator
4. Coordinator routes to the least-loaded worker

## Usage

### Server

```rust
use burn_remote::server::start_websocket;
use burn_ndarray::NdArray;

#[tokio::main]
async fn main() {
    let device = Default::default();
    start_websocket::<NdArray>(device, 3000).await;
}
```

### Client

```rust
use burn_remote::RemoteDevice;
use burn_remote::RemoteBackend;

let device = RemoteDevice::new("ws://localhost:3000");
let backend = RemoteBackend::new(device);
// Use backend for inference...
```

## License

Licensed under either of:
- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or http://www.apache.org/licenses/LICENSE-2.0)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or http://opensource.org/licenses/MIT)

at your option.

