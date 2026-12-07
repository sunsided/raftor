//! The Raftor node binary. For now it installs telemetry and logs its start; serving grains
//! comes with the network transport (ROADMAP).

#![forbid(unsafe_code)]

fn main() {
    let _telemetry = match raftor_telemetry::init() {
        Ok(telemetry) => Some(telemetry),
        Err(error) => {
            eprintln!("telemetry: {error}");
            None
        }
    };

    tracing::info!("raftor node starting");
}
