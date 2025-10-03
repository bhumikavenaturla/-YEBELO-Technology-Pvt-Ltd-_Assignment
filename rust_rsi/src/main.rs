use std::collections::HashMap;
use std::time::Duration;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{StreamConsumer, Consumer};
use rdkafka::message::Message;
use rdkafka::producer::{FutureProducer, FutureRecord};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::time::sleep;

#[derive(Debug, Deserialize)]
struct TradeRecord {
    token_address: String,
    price_in_sol: String,
}

#[derive(Debug, Serialize)]
struct RsiMessage {
    token: String,
    timestamp: String,
    rsi: f64,
}

struct RsiState {
    gains: Vec<f64>,
    losses: Vec<f64>,
    avg_gain: Option<f64>,
    avg_loss: Option<f64>,
    last_price: Option<f64>,
}

impl RsiState {
    fn new() -> Self {
        Self { gains: Vec::new(), losses: Vec::new(), avg_gain: None, avg_loss: None, last_price: None }
    }

    fn update(&mut self, price: f64) -> Option<f64> {
        if let Some(last) = self.last_price {
            let change = price - last;
            let gain = if change > 0.0 { change } else { 0.0 };
            let loss = if change < 0.0 { -change } else { 0.0 };
            self.gains.push(gain);
            self.losses.push(loss);

            if self.gains.len() >= 14 {
                if self.avg_gain.is_none() {
                    let sum_gain: f64 = self.gains.iter().take(14).sum();
                    let sum_loss: f64 = self.losses.iter().take(14).sum();
                    self.avg_gain = Some(sum_gain / 14.0);
                    self.avg_loss = Some(sum_loss / 14.0);
                } else {
                    // Wilder's smoothing
                    let prev_avg_gain = self.avg_gain.unwrap();
                    let prev_avg_loss = self.avg_loss.unwrap();
                    let gain = *self.gains.last().unwrap();
                    let loss = *self.losses.last().unwrap();
                    self.avg_gain = Some((prev_avg_gain * 13.0 + gain) / 14.0);
                    self.avg_loss = Some((prev_avg_loss * 13.0 + loss) / 14.0);
                }

                let avg_gain = self.avg_gain.unwrap();
                let avg_loss = self.avg_loss.unwrap();
                if avg_loss == 0.0 {
                    return Some(100.0);
                }
                let rs = avg_gain / avg_loss;
                let rsi = 100.0 - (100.0 / (1.0 + rs));
                return Some(rsi);
            }
        }
        self.last_price = Some(price);
        None
    }
}

#[tokio::main]
async fn main() {
    // configure consumer & producer
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", "localhost:9092")
        .set("group.id", "rust-rsi-group")
        .set("enable.auto.commit", "true")
        .create()
        .expect("Consumer creation failed");

    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", "localhost:9092")
        .create()
        .expect("Producer creation failed");

    consumer.subscribe(&["trade-data"]).expect("subscribe failed");

    let mut states: HashMap<String, RsiState> = HashMap::new();

    println!("Rust RSI service started, consuming from trade-data");

    loop {
        match consumer.recv().await {
            Err(e) => {
                eprintln!("Kafka error: {:?}", e);
                sleep(Duration::from_secs(1)).await;
            }
            Ok(m) => {
                if let Some(payload) = m.payload_view::<str>().ok().flatten() {
                    // parse as json
                    if let Ok(v): Result<Value, _> = serde_json::from_str(payload) {
                        if let (Some(token), Some(price_val)) = (v.get("token_address"), v.get("price_in_sol")) {
                            let token = token.as_str().unwrap_or_default().to_string();
                            let price_s = price_val.as_str().unwrap_or("0");
                            if let Ok(price) = price_s.parse::<f64>() {
                                let state = states.entry(token.clone()).or_insert_with(RsiState::new);
                                if let Some(rsi) = state.update(price) {
                                    let msg = RsiMessage {
                                        token: token.clone(),
                                        timestamp: chrono::Utc::now().to_rfc3339(),
                                        rsi,
                                    };
                                    let payload = serde_json::to_string(&msg).unwrap();
                                    // publish to rsi-data
                                    let _ = producer.send(
                                        FutureRecord::to("rsi-data").payload(&payload).key(&token),
                                        Duration::from_secs(0),
                                    ).await;
                                    println!("Published RSI for {} = {}", token, rsi);
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}
