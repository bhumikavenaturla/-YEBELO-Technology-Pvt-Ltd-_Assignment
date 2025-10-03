# Pump.fun RSI Project - Assignment Scaffold

This repository contains a fullstack scaffold fulfilling the assignment requirements:
- Docker + Redpanda via docker-compose
- CSV ingestion script (Node.js) -> publishes to `trade-data` topic
- Rust microservice consuming `trade-data`, computing 14-period RSI per token, publishing to `rsi-data`
- SSE server (Node.js) consuming `rsi-data` and exposing it to the NextJS frontend via Server-Sent Events
- NextJS (TypeScript) dashboard displaying price and RSI charts

**Important:** This is a code scaffold. To run locally you will need Docker and Node/Rust toolchains installed.

## Quick start (development)

1. Start Redpanda and Console:
   ```bash
   docker-compose up -d
   ```
2. Create topics:
   ```bash
   ./create_topics.sh
   ```
3. Install and run ingestion script (Node.js):
   ```bash
   cd ingestion
   npm install
   node ingest.js ../trades_data.csv
   ```
   This will publish CSV rows into the `trade-data` topic.

4. Run Rust RSI service:
   - See `rust_rsi/README.md` for instructions. (Use `cargo run`)

5. Run SSE server:
   ```bash
   cd sse-server
   npm install
   node server.js
   ```
   SSE server listens on http://localhost:4000/events

6. Run NextJS dashboard:
   ```bash
   cd next_dashboard
   npm install
   npm run dev
   ```
   Visit http://localhost:3000

## What files are included
- `docker-compose.yml` - Redpanda + Console
- `create_topics.sh` - helper to create topics
- `trades_data.csv` - sample CSV (short, ~10 rows). Replace with provided file if available.
- `ingestion/` - Node producer using kafkajs
- `rust_rsi/` - Rust project skeleton computing RSI and publishing to `rsi-data`
- `sse-server/` - Node consumer of `rsi-data` that exposes SSE
- `next_dashboard/` - Next.js (TypeScript) dashboard using Chart.js

## Notes & Assumptions
- Uses Kafka protocol on Redpanda's default 9092 port.
- The RSI implementation uses the standard 14-period Wilder smoothing.
- The SSE server is a simple bridge for the browser (server-side cannot connect to Kafka directly from the client).
- AI tools were used to assemble this scaffold (document that usage in your submission per assignment rules).

Good luck — adapt, extend, and test. If you want, I can help you wire up CI, GitHub Actions, or create the short demo video script next.
