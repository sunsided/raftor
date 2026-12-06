//! The Raftor node binary. For now it installs telemetry and logs its start; serving grains
//! comes with the network transport (ROADMAP).

#![forbid(unsafe_code)]

fn main() {
    if let Err(error) = raftor_telemetry::init() {
        eprintln!("telemetry: {error}");
    }

    tracing::info!("raftor node starting");
}
