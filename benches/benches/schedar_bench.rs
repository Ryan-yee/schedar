//! Thin entrypoint for `cargo bench -p schedar-bench`.

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    schedar_bench::run().await
}
