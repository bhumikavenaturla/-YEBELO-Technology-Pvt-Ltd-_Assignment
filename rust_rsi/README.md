# Rust RSI Service

This Rust service consumes messages from `trade-data` and publishes RSI values to `rsi-data`.

To run:
- Install Rust toolchain (rustup)
- From `rust_rsi/` run:
  ```bash
  cargo run --release
  ```

Notes:
- Uses `rdkafka` for Kafka connectivity.
- Calculates 14-period RSI per token using Wilder smoothing.
