use reqwest::{header::RETRY_AFTER, Method, StatusCode};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::Value;
use std::{env, time::Duration};
use thiserror::Error;

const BASE_URL: &str = "https://api.infrai.cc";
const MAX_ATTEMPTS: u32 = 5;

#[derive(Debug, Error)]
pub enum InfraiError {
    #[error("INFRAI_API_KEY is not set")]
    MissingApiKey,
    #[error("INFRAI_QUEUE is not set")]
    MissingQueue,
    #[error("request transport failed: {0}")]
    Transport(#[from] reqwest::Error),
    #[error("response envelope could not be decoded: {0}")]
    InvalidEnvelope(serde_json::Error),
    #[error("Infrai rejected the request with HTTP {status}: {code}: {message}")]
    Rejected {
        status: u16,
        code: String,
        message: String,
    },
    #[error("Infrai returned HTTP {0}")]
    Server(u16),
    #[error("HTTP 429 retry budget exhausted")]
    RateLimitExhausted,
}

#[derive(Debug, Deserialize)]
struct Envelope<T> {
    ok: bool,
    data: Option<T>,
    error: Option<ApiError>,
    #[allow(dead_code)]
    metadata: Option<Value>,
}

#[derive(Debug, Deserialize)]
struct ApiError {
    code: String,
    #[serde(default)]
    message: String,
    #[serde(default)]
    hint: String,
}

#[derive(Debug, Deserialize)]
pub struct PublishedMessage {
    pub message_id: String,
}

#[derive(Debug, Deserialize)]
pub struct ConsumedBatch {
    #[serde(default)]
    pub items: Vec<QueueMessage>,
}

#[derive(Debug, Deserialize)]
pub struct QueueMessage {
    pub message_id: String,
    pub payload: Value,
}

#[derive(Debug, Clone)]
pub struct InfraiClient {
    http: reqwest::Client,
    api_key: String,
    queue: String,
}

impl InfraiClient {
    pub fn from_env() -> Result<Self, InfraiError> {
        let api_key = env::var("INFRAI_API_KEY").map_err(|_| InfraiError::MissingApiKey)?;
        let queue = env::var("INFRAI_QUEUE").map_err(|_| InfraiError::MissingQueue)?;
        Ok(Self {
            http: reqwest::Client::new(),
            api_key,
            queue,
        })
    }

    // Canonical call-site marker: infrai.queue.publish
    pub async fn publish<T: Serialize>(
        &self,
        payload: &T,
        idempotency_key: &str,
    ) -> Result<PublishedMessage, InfraiError> {
        self.post(
            "/v1/queue/publish",
            &serde_json::json!({ "queue": self.queue, "payload": payload }),
            Some(idempotency_key),
        )
        .await
    }

    pub async fn consume(
        &self,
        max_messages: usize,
        visibility_timeout: u64,
    ) -> Result<ConsumedBatch, InfraiError> {
        self.post(
            "/v1/queue/consume",
            &serde_json::json!({
                "queue": self.queue,
                "max_messages": max_messages,
                "visibility_timeout": visibility_timeout
            }),
            None,
        )
        .await
    }

    pub async fn ack(&self, message_id: &str) -> Result<Value, InfraiError> {
        self.post(
            "/v1/queue/ack",
            &serde_json::json!({ "queue": self.queue, "message_id": message_id }),
            None,
        )
        .await
    }

    async fn post<B: Serialize, T: DeserializeOwned>(
        &self,
        path: &str,
        body: &B,
        idempotency_key: Option<&str>,
    ) -> Result<T, InfraiError> {
        for attempt in 0..MAX_ATTEMPTS {
            let mut request = self
                .http
                .request(Method::POST, format!("{BASE_URL}{path}"))
                .bearer_auth(&self.api_key)
                .json(body);
            if let Some(key) = idempotency_key {
                request = request.header("Idempotency-Key", key);
            }

            let response = request.send().await?;
            let status = response.status();
            let retry_after = response
                .headers()
                .get(RETRY_AFTER)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<u64>().ok());
            let bytes = response.bytes().await?;
            let envelope: Envelope<T> =
                serde_json::from_slice(&bytes).map_err(InfraiError::InvalidEnvelope)?;

            if status == StatusCode::TOO_MANY_REQUESTS {
                if attempt + 1 == MAX_ATTEMPTS {
                    return Err(InfraiError::RateLimitExhausted);
                }
                let seconds = retry_after.unwrap_or(1_u64 << attempt);
                tokio::time::sleep(Duration::from_secs(seconds)).await;
                continue;
            }

            if !envelope.ok {
                let error = envelope.error.unwrap_or(ApiError {
                    code: "request_rejected".into(),
                    message: "request was rejected".into(),
                    hint: String::new(),
                });
                return Err(InfraiError::Rejected {
                    status: status.as_u16(),
                    code: error.code,
                    message: if error.message.is_empty() {
                        error.hint
                    } else {
                        error.message
                    },
                });
            }
            if status.is_server_error() {
                return Err(InfraiError::Server(status.as_u16()));
            }
            return envelope.data.ok_or_else(|| {
                InfraiError::InvalidEnvelope(serde_json::Error::io(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "successful envelope has no data",
                )))
            });
        }
        Err(InfraiError::RateLimitExhausted)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejection_envelope_accepts_message_and_hint() {
        let envelope: Envelope<Value> = serde_json::from_value(serde_json::json!({
            "ok": false,
            "error": {
                "code": "QUEUE_NOT_FOUND",
                "message": "Queue does not exist",
                "hint": "Create a queue first"
            }
        }))
        .unwrap();
        let error = envelope.error.unwrap();
        assert_eq!(error.message, "Queue does not exist");
        assert_eq!(error.hint, "Create a queue first");
    }
}
