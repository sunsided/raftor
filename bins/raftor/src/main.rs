fn main() {
    if let Err(error) = raftor_telemetry::init() {
        eprintln!("telemetry: {error}");
    }

    tracing::info!("raftor node starting");
}
