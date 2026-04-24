use chrono::DateTime;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Event {
    pub topic: String,

    pub event_id: String,

    pub timestamp: String,

    pub source: String,

    #[serde(default)]
    pub payload: HashMap<String, serde_json::Value>,
}

impl Event {
    pub fn validate(&self) -> Result<(), String> {
        if self.topic.trim().is_empty() {
            return Err("topic tidak boleh kosong".into());
        }

        let topic_valid = self
            .topic
            .chars()
            .all(|c| c.is_alphanumeric() || c == '-' || c == '_' || c == '.');
        if !topic_valid {
            return Err(format!(
                "topic '{}' mengandung karakter tidak valid. Gunakan hanya huruf, angka, '-', '_', '.'",
                self.topic
            ));
        }

        if self.event_id.trim().is_empty() {
            return Err("event_id tidak boleh kosong".into());
        }

        let ts_normalized = self.timestamp.replace('Z', "+00:00");
        if DateTime::parse_from_rfc3339(&ts_normalized).is_err() {
            return Err(format!(
                "timestamp '{}' bukan format ISO8601 yang valid",
                self.timestamp
            ));
        }

        if self.source.trim().is_empty() {
            return Err("source tidak boleh kosong".into());
        }

        Ok(())
    }
}

#[derive(Debug, Deserialize)]
pub struct PublishRequest {
    pub events: Vec<Event>,
}

#[derive(Debug, Serialize)]
pub struct PublishResponse {
    pub received: usize,
    pub message: String,
}

#[derive(Debug, Serialize)]
pub struct StatsResponse {
    pub received: u64,

    pub unique_processed: u64,

    pub duplicate_dropped: u64,

    pub topics: Vec<String>,

    pub uptime_seconds: f64,
}

#[derive(Debug, Serialize)]
pub struct EventsResponse {
    pub topic: Option<String>,
    pub count: usize,
    pub events: Vec<Event>,
}

#[derive(Debug, Serialize)]
pub struct ErrorResponse {
    pub error: String,
}
