use std::{
    sync::mpsc::{self, Receiver, Sender},
    thread,
};

use crate::{batcher::Batcher, poller::BinanceKline};

pub mod batcher;
pub mod poller;

#[tokio::main]
async fn main() {
    let (tx, rx): (Sender<BinanceKline>, Receiver<BinanceKline>) = mpsc::channel();
    thread::spawn(move || async {
        let mut batcher = Batcher::new(rx).await;
        batcher.initialize().await;
    });
    poller::poller(tx).await;
}
