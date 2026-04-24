use crate::aggregator::{get_events, publish_events, SharedState};
use crate::models::{
    ErrorResponse, EventsResponse, PublishRequest, PublishResponse, StatsResponse,
};
use axum::{
    extract::{Query, State},
    http::StatusCode,
    response::{IntoResponse, Json, Response},
};
use serde::Deserialize;
use std::sync::atomic::Ordering;

pub async fn handle_publish(
    State(state): State<SharedState>,
    Json(body): Json<PublishRequest>,
) -> Response {

    if body.events.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse {
                error: "events list tidak boleh kosong".into(),
            }),
        )
            .into_response();
    }

    for (i, event) in body.events.iter().enumerate() {
        if let Err(e) = event.validate() {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(ErrorResponse {
                    error: format!("Event ke-{} tidak valid: {}", i + 1, e),
                }),
            )
                .into_response();
        }
    }

    let count = publish_events(&state, body.events).await;

    (
        StatusCode::ACCEPTED,
        Json(PublishResponse {
            received: count,
            message: format!("{count} event berhasil di-queue untuk diproses."),
        }),
    )
        .into_response()
}

pub async fn handle_publish_single(
    State(state): State<SharedState>,
    Json(event): Json<crate::models::Event>,
) -> Response {
    if let Err(e) = event.validate() {
        return (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(ErrorResponse {
                error: format!("Event tidak valid: {e}"),
            }),
        )
            .into_response();
    }

    publish_events(&state, vec![event]).await;

    (
        StatusCode::ACCEPTED,
        Json(PublishResponse {
            received: 1,
            message: "1 event berhasil di-queue.".into(),
        }),
    )
        .into_response()
}

#[derive(Deserialize)]
pub struct EventsQuery {
    topic: Option<String>,
}

pub async fn handle_get_events(
    State(state): State<SharedState>,
    Query(params): Query<EventsQuery>,
) -> impl IntoResponse {
    let events = get_events(&state, params.topic.as_deref());
    let count = events.len();

    Json(EventsResponse {
        topic: params.topic,
        count,
        events,
    })
}

pub async fn handle_get_stats(State(state): State<SharedState>) -> impl IntoResponse {
    let received = state.received.load(Ordering::Relaxed);
    let unique_processed = state.unique_processed.load(Ordering::Relaxed);
    let duplicate_dropped = state.duplicate_dropped.load(Ordering::Relaxed);
    let topics = state.dedup_store.get_all_topics().unwrap_or_default();

    let uptime_seconds = state.start_time.elapsed().as_secs_f64();

    Json(StatsResponse {
        received,
        unique_processed,
        duplicate_dropped,
        topics,
        uptime_seconds,
    })
}

pub async fn handle_health() -> impl IntoResponse {
    Json(serde_json::json!({ "status": "ok" }))
}
