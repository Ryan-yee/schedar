//! Generated Protobuf/gRPC types for `schedar.worker.v1` and conversions to `schedar-core`.

mod convert;

pub mod schedar {
    pub mod worker {
        #[allow(clippy::result_large_err)]
        pub mod v1 {
            tonic::include_proto!("schedar.worker.v1");
        }
    }
}

pub use schedar::worker::v1;
