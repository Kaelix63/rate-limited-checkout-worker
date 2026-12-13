use crate::{
    commerce::{fulfill_checkout, CheckoutError, CheckoutJob, FulfillmentResult},
    infrai::{InfraiClient, InfraiError, QueueMessage},
};
use std::{sync::Arc, time::Duration};
use thiserror::Error;
use tokio::{sync::Mutex, task::JoinSet};

#[derive(Debug, Error)]
pub enum WorkerError {
    #[error(transparent)]
    Api(#[from] InfraiError),
    #[error("message {message_id} has invalid checkout JSON: {source}")]
    InvalidJob {
        message_id: String,
        source: serde_json::Error,
    },
    #[error(transparent)]
    Checkout(#[from] CheckoutError),
    #[error("worker task stopped: {0}")]
    Join(#[from] tokio::task::JoinError),
}

pub async fn run_batch(
    infrai: InfraiClient,
    concurrency: usize,
    starts_per_second: u32,
) -> Result<Vec<FulfillmentResult>, WorkerError> {
    let batch = infrai.consume(concurrency, 60).await?;
    let tick = Duration::from_secs_f64(1.0 / f64::from(starts_per_second.max(1)));
    let limiter = Arc::new(Mutex::new(tokio::time::interval(tick)));
    let mut tasks = JoinSet::new();

    for message in batch.items.into_iter().take(concurrency) {
        let client = infrai.clone();
        let limiter = Arc::clone(&limiter);
        tasks.spawn(async move {
            limiter.lock().await.tick().await;
            process_message(&client, message).await
        });
    }

    let mut completed = Vec::new();
    while let Some(result) = tasks.join_next().await {
        completed.push(result??);
    }
    Ok(completed)
}

async fn process_message(
    infrai: &InfraiClient,
    message: QueueMessage,
) -> Result<FulfillmentResult, WorkerError> {
    let job: CheckoutJob =
        serde_json::from_value(message.payload).map_err(|source| WorkerError::InvalidJob {
            message_id: message.message_id.clone(),
            source,
        })?;
    let result = fulfill_checkout(job)?;

    println!(
        "receipt order={} recipient={} amount_cents={}",
        result.receipt.order_id, result.receipt.recipient, result.receipt.amount_cents
    );
    println!(
        "order_update order={} status={:?}",
        result.order_update.order_id, result.order_update.status
    );

    infrai.ack(&message.message_id).await?;
    Ok(result)
}
