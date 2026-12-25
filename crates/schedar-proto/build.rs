use std::env;
use std::fs;
use std::path::PathBuf;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=../../proto/schedar/worker/v1/worker.proto");
    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(
            &["../../proto/schedar/worker/v1/worker.proto"],
            &["../../proto"],
        )?;

    // `rpc Connect` collides with `WorkerServiceClient::connect<D>(dst)` in tonic-build 0.12.
    // Rename only the streaming RPC method on the generated client while preserving the proto
    // contract and wire path (`/schedar.worker.v1.WorkerService/Connect`).
    let out_dir = PathBuf::from(env::var("OUT_DIR")?);
    let generated_path = out_dir.join("schedar.worker.v1.rs");
    let generated = fs::read_to_string(&generated_path)?;

    let target = "pub async fn connect(\n            &mut self,";
    let replacement = "pub async fn connect_stream(\n            &mut self,";
    let occurrences = generated.matches(target).count();
    assert_eq!(
        occurrences, 1,
        "expected exactly 1 colliding `WorkerServiceClient::connect(&mut self, ...)` method, found {occurrences}"
    );
    fs::write(&generated_path, generated.replacen(target, replacement, 1))?;

    Ok(())
}
