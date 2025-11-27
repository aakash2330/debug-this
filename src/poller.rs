use futures::{SinkExt, StreamExt};
use serde::Deserialize;
use std::sync::mpsc::Sender;
use tokio_tungstenite::connect_async;
use tungstenite::Message;

#[derive(Debug, Deserialize)]
pub struct BinanceKline {
    pub t: u64,
    pub s: String,

    #[serde(deserialize_with = "parse_decimal_to_u32")]
    pub c: u32,

    pub n: u32,
}

// Custom deserializer to parse decimal string to u32
fn parse_decimal_to_u32<'de, D>(deserializer: D) -> Result<u32, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de::Error;
    let s = String::deserialize(deserializer)?;
    // Parse as f64 first, then truncate to u32
    let f: f64 = s.parse().map_err(Error::custom)?;
    Ok(f as u32)
}

const BINANCE_WS_URL: &str = "wss://stream.binance.com:9443/ws";

pub async fn poller(tx: Sender<BinanceKline>) {
    println!("hi there-----++++++++");
    let (mut socket, _) = connect_async(BINANCE_WS_URL)
        .await
        .expect("failed to connect");

    println!("message-----++++++++");
    println!("Connected.Now Subscribing to btcusdt");

    let subscribe_msg = serde_json::json!({
        "method": "SUBSCRIBE",
        "params": ["btcusdt@kline_1s"],
        "id": 1
    })
    .to_string();

    socket.send(Message::Text(subscribe_msg)).await.unwrap();

    println!("Subscription sent.");

    while let Some(msg) = socket.next().await {
        let msg = msg.unwrap();
        match msg {
            Message::Text(text) => {
                let msg: serde_json::Value = serde_json::from_str(&text).unwrap();
                if msg.get("result").is_some() {
                } else {
                    let info = msg.get("k").unwrap().clone();
                    let data: BinanceKline = serde_json::from_value(info).unwrap();
                    tx.send(data).unwrap();
                }
            }
            _ => continue,
        }
    }
}
