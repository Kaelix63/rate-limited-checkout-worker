use checkout_fulfillment_worker::{
    commerce::CheckoutJob, infrai::InfraiClient, queue_worker::run_batch,
};
use std::env;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let infrai = InfraiClient::from_env()?;
    let command = env::args().nth(1).unwrap_or_else(|| "work".into());

    match command.as_str() {
        "publish" => {
            let job = CheckoutJob {
                order_id: "ord_1042".into(),
                customer_email: env::args()
                    .nth(2)
                    .ok_or("publish requires a recipient argument")?,
                amount_cents: 7_500,
                paid: true,
                requires_shipping: true,
            };
            let key = format!("checkout:{}", job.order_id);
            let published = infrai.publish(&job, &key).await?;
            println!("published message={}", published.message_id);
        }
        "work" => {
            let completed = run_batch(infrai, 8, 4).await?;
            println!("completed orders={}", completed.len());
        }
        other => return Err(format!("unknown command: {other}; use publish or work").into()),
    }
    Ok(())
}
