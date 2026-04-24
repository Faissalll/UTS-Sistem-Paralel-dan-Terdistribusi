use crate::dedup_store::DedupStore;
use crate::models::Event;
use anyhow::Result;
use chrono::Utc;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use tokio::sync::mpsc;
use tracing::{info, warn};

const QUEUE_CAPACITY: usize = 100_000;

pub struct AggregatorState {
    pub sender: mpsc::Sender<Event>,

    pub events: Arc<RwLock<HashMap<String, Vec<Event>>>>,

    pub dedup_store: DedupStore,

    pub received: Arc<AtomicU64>,
    pub unique_processed: Arc<AtomicU64>,
    pub duplicate_dropped: Arc<AtomicU64>,

    pub start_time: std::time::Instant,
}

pub type SharedState = Arc<AggregatorState>;

pub fn create_aggregator(dedup_store: DedupStore) -> SharedState {
    let (sender, receiver) = mpsc::channel::<Event>(QUEUE_CAPACITY);

    let state = Arc::new(AggregatorState {
        sender,
        events: Arc::new(RwLock::new(HashMap::new())),
        dedup_store,
        received: Arc::new(AtomicU64::new(0)),
        unique_processed: Arc::new(AtomicU64::new(0)),
        duplicate_dropped: Arc::new(AtomicU64::new(0)),
        start_time: std::time::Instant::now(),
    });

    let state_for_consumer = Arc::clone(&state);

    tokio::spawn(consumer_loop(state_for_consumer, receiver));

    info!("Aggregator consumer dimulai (kapasitas queue: {QUEUE_CAPACITY})");
    state
}

async fn consumer_loop(state: SharedState, mut receiver: mpsc::Receiver<Event>) {
    info!("Consumer loop berjalan...");

    while let Some(event) = receiver.recv().await {
        process_event(&state, event).await;
    }

    info!("Consumer loop selesai (semua sender telah di-drop).");
}

async fn process_event(state: &SharedState, event: Event) {
    let now = Utc::now().to_rfc3339();

    let is_new = match state
        .dedup_store
        .mark_processed(&event.topic, &event.event_id, &now)
    {
        Ok(result) => result,
        Err(e) => {
            warn!("DedupStore error saat mark_processed: {e}");
            return;
        }
    };

    if !is_new {
        state.duplicate_dropped.fetch_add(1, Ordering::Relaxed);

        warn!(
            "[DUPLICATE DROPPED] topic={:?} event_id={:?}",
            event.topic, event.event_id
        );
        return;
    }

    {
        let mut events_map = state
            .events
            .write()
            .expect("RwLock poisoned");

        events_map
            .entry(event.topic.clone())
            .or_insert_with(Vec::new)
            .push(event.clone());
    }

    state.unique_processed.fetch_add(1, Ordering::Relaxed);

    info!(
        "[PROCESSED] topic={:?} event_id={:?} source={:?}",
        event.topic, event.event_id, event.source
    );
}

pub async fn publish_events(state: &SharedState, events: Vec<Event>) -> usize {
    let count = events.len();

    for event in events {
        state.received.fetch_add(1, Ordering::Relaxed);

        if let Err(e) = state.sender.send(event).await {
            warn!("Gagal mengirim event ke queue: {e}");
        }
    }

    count
}

pub fn get_events(state: &SharedState, topic_filter: Option<&str>) -> Vec<Event> {
    let events_map = state.events.read().expect("RwLock poisoned");

    match topic_filter {
        Some(topic) => {
            events_map.get(topic).cloned().unwrap_or_default()
        }
        None => {
            events_map.values().flatten().cloned().collect()
        }
    }
}
