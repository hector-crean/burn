//! Simple burn-remote server example.
//!
//! This example demonstrates how to start a burn-remote server that
//! clients can connect to for distributed inference.
//!
//! # Usage
//!
//! ```bash
//! # Start the server on port 3000
//! cargo run --example remote_server --features server -- --port 3000
//!
//! # Or use default port 3000
//! cargo run --example remote_server --features server
//! ```

use clap::Parser;
use log::info;

#[cfg(feature = "server")]
use burn_ndarray::NdArray;
#[cfg(feature = "server")]
use burn_remote::server::start_websocket_async;

#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    /// Port to listen on
    #[arg(short, long, default_value_t = 3000)]
    port: u16,
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();

    let args = Args::parse();

    #[cfg(feature = "server")]
    {
        let device = Default::default();
        info!("Starting burn-remote server on port {}", args.port);
        info!(
            "Server will accept connections at ws://localhost:{}/request and ws://localhost:{}/response",
            args.port, args.port
        );
        start_websocket_async::<NdArray>(device, args.port).await;
    }

    #[cfg(not(feature = "server"))]
    {
        eprintln!("Server feature not enabled. Enable it with --features server");
    }
}
