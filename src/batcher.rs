use std::env;
use std::sync::mpsc::Receiver;

use dotenvy::dotenv;
use sqlx::{PgPool, Pool, Postgres, QueryBuilder};

use crate::poller::BinanceKline;

pub struct Batcher {
    buffer: Vec<BinanceKline>,
    rx: Receiver<BinanceKline>,
    pool: Pool<Postgres>,
}

impl Batcher {
    pub async fn new(rx: Receiver<BinanceKline>) -> Self {
        dotenv().ok();
        let key = "DATABASE_URL";
        let db_url = env::var(key).expect("DATABASE_URL MISSING");
        let pool = PgPool::connect(&db_url).await.unwrap();

        let result = sqlx::query!("SELECT * FROM trades")
            .fetch_all(&pool)
            .await
            .unwrap();

        println!("{:?}", result);

        let buffer: Vec<BinanceKline> = vec![];
        Batcher { buffer, rx, pool }
    }

    pub async fn initialize(&mut self) {
        println!("batcher is listnening");
        loop {
            if let Ok(data) = self.rx.recv() {
                println!(">>>>{:?}", &data);
                self.buffer.push(data);
                if self.buffer.len() >= 10 {
                    let mut query_builder: QueryBuilder<Postgres> = QueryBuilder::new(
                        "INSERT INTO trades (ts, symbol, price, size) "
                    );

                    query_builder.push_values(&self.buffer, |mut b, data| {
                        b.push_bind(data.t as i64)
                         .push_bind(data.s.clone())
                         .push_bind(data.c as i64)
                         .push_bind(data.n as i64);
                    });

                    query_builder.build().execute(&self.pool).await.unwrap();
                    println!("Inserted {} trades", self.buffer.len());
                    self.buffer.clear();
                }
            }
        }
    }
}
