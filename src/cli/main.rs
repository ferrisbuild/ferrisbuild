//! Lightweight `ferris-cli` binary entry point (no embedded server or UI).

#[tokio::main]
async fn main() {
    if let Err(e) = ferris_cli::run().await {
        eprintln!("error: {e:#}");
        std::process::exit(1);
    }
}
