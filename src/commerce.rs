use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct CheckoutJob {
    pub order_id: String,
    pub customer_email: String,
    pub amount_cents: u64,
    pub paid: bool,
    pub requires_shipping: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FulfillmentResult {
    pub receipt: Receipt,
    pub order_update: CustomerOrderUpdate,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Receipt {
    pub order_id: String,
    pub recipient: String,
    pub amount_cents: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CustomerOrderUpdate {
    pub order_id: String,
    pub status: OrderStatus,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderStatus {
    ReadyToShip,
    Fulfilled,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum CheckoutError {
    #[error("order {0} has not been paid")]
    PaymentRequired(String),
}

pub fn fulfill_checkout(job: CheckoutJob) -> Result<FulfillmentResult, CheckoutError> {
    if !job.paid {
        return Err(CheckoutError::PaymentRequired(job.order_id));
    }

    let status = if job.requires_shipping {
        OrderStatus::ReadyToShip
    } else {
        OrderStatus::Fulfilled
    };

    Ok(FulfillmentResult {
        receipt: Receipt {
            order_id: job.order_id.clone(),
            recipient: job.customer_email,
            amount_cents: job.amount_cents,
        },
        order_update: CustomerOrderUpdate {
            order_id: job.order_id,
            status,
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paid_physical_checkout_emits_receipt_and_shipping_update() {
        let result = fulfill_checkout(CheckoutJob {
            order_id: "ord_1042".into(),
            customer_email: "buyer@example.com".into(),
            amount_cents: 7_500,
            paid: true,
            requires_shipping: true,
        })
        .unwrap();

        assert_eq!(result.receipt.amount_cents, 7_500);
        assert_eq!(result.receipt.recipient, "buyer@example.com");
        assert_eq!(result.order_update.status, OrderStatus::ReadyToShip);
    }

    #[test]
    fn unpaid_checkout_stays_unacknowledged_by_returning_a_domain_error() {
        let error = fulfill_checkout(CheckoutJob {
            order_id: "ord_1043".into(),
            customer_email: "buyer@example.com".into(),
            amount_cents: 2_000,
            paid: false,
            requires_shipping: false,
        })
        .unwrap_err();

        assert_eq!(error, CheckoutError::PaymentRequired("ord_1043".into()));
    }
}
