use crate::{
    CoCo, CoCoError,
    db::Database,
    model::{CoCoClass, CoCoObject, CoCoRule},
};
use axum::{
    Json, Router,
    extract::{
        FromRef, Path, Query, State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::StatusCode,
    response::IntoResponse,
    routing::get,
};
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use tokio::sync::broadcast::error::RecvError;
use tracing::{error, warn};

#[derive(Deserialize)]
pub struct ObjectsQuery {
    pub classes: Option<String>,
}

#[derive(Deserialize)]
pub struct SetValuesQuery {
    pub timestamp: Option<Timestamp>,
}

#[derive(Serialize)]
struct CreatedResponse {
    id: String,
}

pub fn coco_routes<S, D>() -> Router<S>
where
    S: Clone + Send + Sync + 'static,
    D: Database,
    CoCo<D>: FromRef<S>,
{
    Router::new()
        .route("/classes", get(get_classes::<D>).post(create_class::<D>))
        .route("/classes/{name}", get(get_class::<D>))
        .route("/rules", get(get_rules::<D>).post(create_rule::<D>))
        .route("/rules/{name}", get(get_rule::<D>))
        .route("/objects", get(get_objects::<D>).post(create_object::<D>))
        .route("/objects/{id}", get(get_object::<D>).patch(set_values::<D>))
        .route("/ws", get(ws_handler::<D>))
}

async fn get_classes<D: Database>(State(coco): State<CoCo<D>>) -> Result<Json<Vec<CoCoClass>>, CoCoError> {
    Ok(Json(coco.get_classes().await?))
}

async fn create_class<D: Database>(State(coco): State<CoCo<D>>, Json(class): Json<CoCoClass>) -> Result<StatusCode, CoCoError> {
    coco.create_class(class).await?;
    Ok(StatusCode::CREATED)
}

async fn get_class<D: Database>(State(coco): State<CoCo<D>>, Path(name): Path<String>) -> Result<Json<CoCoClass>, CoCoError> {
    Ok(Json(coco.get_class(name).await?))
}

async fn get_rules<D: Database>(State(coco): State<CoCo<D>>) -> Result<Json<Vec<CoCoRule>>, CoCoError> {
    Ok(Json(coco.get_rules().await?))
}

async fn create_rule<D: Database>(State(coco): State<CoCo<D>>, Json(rule): Json<CoCoRule>) -> Result<StatusCode, CoCoError> {
    coco.create_rule(rule).await?;
    Ok(StatusCode::CREATED)
}

async fn get_rule<D: Database>(State(coco): State<CoCo<D>>, Path(name): Path<String>) -> Result<Json<CoCoRule>, CoCoError> {
    Ok(Json(coco.get_rule(name).await?))
}

async fn get_objects<D: Database>(State(coco): State<CoCo<D>>, Query(query): Query<ObjectsQuery>) -> Result<Json<Vec<CoCoObject>>, CoCoError> {
    let class_names: Vec<String> = query.classes.into_iter().flat_map(|s| s.split(',').map(str::trim).filter(|c| !c.is_empty()).map(str::to_owned).collect::<Vec<_>>()).collect();

    let objects = if class_names.is_empty() { coco.get_objects().await? } else { coco.get_objects_by_classes(class_names).await? };

    Ok(Json(objects))
}

async fn create_object<D: Database>(State(coco): State<CoCo<D>>, Json(raw): Json<JsonValue>) -> Result<(StatusCode, Json<CreatedResponse>), CoCoError> {
    let id = coco.create_object_from_json(raw).await?;
    Ok((StatusCode::CREATED, Json(CreatedResponse { id })))
}

async fn get_object<D: Database>(State(coco): State<CoCo<D>>, Path(id): Path<String>) -> Result<Json<CoCoObject>, CoCoError> {
    Ok(Json(coco.get_object(id).await?))
}

async fn set_values<D: Database>(State(coco): State<CoCo<D>>, Path(id): Path<String>, Query(query): Query<SetValuesQuery>, Json(raw): Json<JsonValue>) -> Result<StatusCode, CoCoError> {
    coco.set_values_from_json(id, raw, query.timestamp).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn ws_handler<D: Database>(State(coco): State<CoCo<D>>, ws: WebSocketUpgrade) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_socket(socket, coco))
}

async fn handle_socket<D: Database>(mut socket: WebSocket, coco: CoCo<D>) {
    let mut rx = coco.subscribe();

    loop {
        tokio::select! {
            event = rx.recv() => {
                match event {
                    Ok(ev) => match serde_json::to_string(&ev) {
                        Ok(text) => {
                            if socket.send(Message::Text(text.into())).await.is_err() {
                                break;
                            }
                        }
                        Err(e) => error!("Failed to serialize CoCoEvent: {e}"),
                    },
                    Err(RecvError::Lagged(skipped)) => {
                        warn!("WebSocket client lagged, skipped {skipped} events");
                    }
                    Err(RecvError::Closed) => break,
                }
            }
            msg = socket.recv() => {
                match msg {
                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                    _ => {}
                }
            }
        }
    }
}
