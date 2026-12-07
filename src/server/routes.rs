use crate::{
    CoCo, CoCoEvent,
    db::Database,
    model::{CoCoClass, CoCoObject, CoCoRule},
    server::error::ServerError,
};
use axum::{
    Json, Router,
    extract::{
        FromRef, FromRequestParts, Path, Query, State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::{StatusCode, request::Parts},
    response::IntoResponse,
    routing::get,
};
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use std::{
    collections::{HashMap, HashSet},
    convert::Infallible,
};
use tokio::sync::broadcast::error::RecvError;
use tracing::{error, warn};

#[cfg(feature = "auth")]
use crate::server::auth::{Claims, Role, Scope};

#[derive(Clone)]
struct Caller {
    #[cfg(feature = "auth")]
    role: Option<Role>,
}

impl Caller {
    fn is_admin(&self) -> bool {
        #[cfg(feature = "auth")]
        {
            self.role.as_ref().is_none_or(Role::is_admin)
        }
        #[cfg(not(feature = "auth"))]
        {
            true
        }
    }

    fn require_admin(&self) -> Result<(), ServerError> {
        if self.is_admin() { Ok(()) } else { Err(ServerError::Forbidden) }
    }

    fn can_read_all(&self) -> bool {
        #[cfg(feature = "auth")]
        {
            match &self.role {
                None | Some(Role::Admin) => true,
                Some(Role::User { grants }) => grants.iter().any(|g| matches!(g.scope, Scope::AllObjects)),
            }
        }
        #[cfg(not(feature = "auth"))]
        {
            true
        }
    }

    fn can_read(&self, object_id: &str, effective_classes: &HashSet<String>) -> bool {
        #[cfg(feature = "auth")]
        {
            self.role.as_ref().is_none_or(|r| r.can_read(object_id, effective_classes))
        }
        #[cfg(not(feature = "auth"))]
        {
            let _ = (object_id, effective_classes);
            true
        }
    }

    fn can_write(&self, object_id: &str, effective_classes: &HashSet<String>) -> bool {
        #[cfg(feature = "auth")]
        {
            self.role.as_ref().is_none_or(|r| r.can_write(object_id, effective_classes))
        }
        #[cfg(not(feature = "auth"))]
        {
            let _ = (object_id, effective_classes);
            true
        }
    }

    fn can_create_object(&self, effective_classes: &HashSet<String>) -> bool {
        #[cfg(feature = "auth")]
        {
            self.role.as_ref().is_none_or(|r| r.can_create_object(effective_classes))
        }
        #[cfg(not(feature = "auth"))]
        {
            let _ = effective_classes;
            true
        }
    }
}

impl<S: Send + Sync> FromRequestParts<S> for Caller {
    type Rejection = Infallible;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        #[cfg(feature = "auth")]
        let role = parts.extensions.get::<Claims>().map(|c| c.role.clone());
        #[cfg(not(feature = "auth"))]
        let _ = parts;

        Ok(Self {
            #[cfg(feature = "auth")]
            role,
        })
    }
}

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

async fn get_classes<D: Database>(State(coco): State<CoCo<D>>) -> Result<Json<Vec<CoCoClass>>, ServerError> {
    Ok(Json(coco.get_classes().await?))
}

async fn create_class<D: Database>(caller: Caller, State(coco): State<CoCo<D>>, Json(class): Json<CoCoClass>) -> Result<StatusCode, ServerError> {
    caller.require_admin()?;
    coco.create_class(class).await?;
    Ok(StatusCode::CREATED)
}

async fn get_class<D: Database>(State(coco): State<CoCo<D>>, Path(name): Path<String>) -> Result<Json<CoCoClass>, ServerError> {
    Ok(Json(coco.get_class(name).await?))
}

async fn get_rules<D: Database>(State(coco): State<CoCo<D>>) -> Result<Json<Vec<CoCoRule>>, ServerError> {
    Ok(Json(coco.get_rules().await?))
}

async fn create_rule<D: Database>(caller: Caller, State(coco): State<CoCo<D>>, Json(rule): Json<CoCoRule>) -> Result<StatusCode, ServerError> {
    caller.require_admin()?;
    coco.create_rule(rule).await?;
    Ok(StatusCode::CREATED)
}

async fn get_rule<D: Database>(State(coco): State<CoCo<D>>, Path(name): Path<String>) -> Result<Json<CoCoRule>, ServerError> {
    Ok(Json(coco.get_rule(name).await?))
}

async fn get_objects<D: Database>(caller: Caller, State(coco): State<CoCo<D>>, Query(query): Query<ObjectsQuery>) -> Result<Json<Vec<CoCoObject>>, ServerError> {
    let class_names: Vec<String> = query.classes.into_iter().flat_map(|s| s.split(',').map(str::trim).filter(|c| !c.is_empty()).map(str::to_owned).collect::<Vec<_>>()).collect();

    let mut objects = if class_names.is_empty() { coco.get_objects().await? } else { coco.get_objects_by_classes(class_names).await? };

    if !caller.can_read_all() {
        let ancestors = coco.get_class_ancestors().await?;
        objects.retain(|obj| {
            let id = obj.id.as_deref().unwrap_or_default();
            let effective = effective_classes(&obj.classes, &ancestors);
            caller.can_read(id, &effective)
        });
    }

    Ok(Json(objects))
}

async fn create_object<D: Database>(caller: Caller, State(coco): State<CoCo<D>>, Json(raw): Json<JsonValue>) -> Result<(StatusCode, Json<CreatedResponse>), ServerError> {
    let id = if caller.is_admin() {
        coco.create_object_from_json(raw).await?
    } else {
        let object = coco.parse_object(raw).await?;
        let effective = coco.resolve_classes(object.classes.clone()).await?;
        if !caller.can_create_object(&effective) {
            return Err(ServerError::Forbidden);
        }
        coco.create_object(object).await?
    };

    Ok((StatusCode::CREATED, Json(CreatedResponse { id })))
}

async fn get_object<D: Database>(caller: Caller, State(coco): State<CoCo<D>>, Path(id): Path<String>) -> Result<Json<CoCoObject>, ServerError> {
    if !caller.can_read_all() {
        let effective = coco.get_object_classes(id.clone()).await?;
        if !caller.can_read(&id, &effective) {
            return Err(ServerError::Forbidden);
        }
    }

    Ok(Json(coco.get_object(id).await?))
}

async fn set_values<D: Database>(caller: Caller, State(coco): State<CoCo<D>>, Path(id): Path<String>, Query(query): Query<SetValuesQuery>, Json(raw): Json<JsonValue>) -> Result<StatusCode, ServerError> {
    if !caller.is_admin() {
        let effective = coco.get_object_classes(id.clone()).await?;
        if !caller.can_write(&id, &effective) {
            return Err(ServerError::Forbidden);
        }
    }

    coco.set_values_from_json(id, raw, query.timestamp).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn ws_handler<D: Database>(caller: Caller, State(coco): State<CoCo<D>>, ws: WebSocketUpgrade) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_socket(socket, coco, caller))
}

async fn handle_socket<D: Database>(mut socket: WebSocket, coco: CoCo<D>, caller: Caller) {
    let mut rx = coco.subscribe();

    loop {
        tokio::select! {
            event = rx.recv() => {
                match event {
                    Ok(ev) => {
                        if !should_forward(&ev, &coco, &caller).await {
                            continue;
                        }
                        match serde_json::to_string(&ev) {
                            Ok(text) => {
                                if socket.send(Message::Text(text.into())).await.is_err() {
                                    break;
                                }
                            }
                            Err(e) => error!("Failed to serialize CoCoEvent: {e}"),
                        }
                    }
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

async fn should_forward<D: Database>(event: &CoCoEvent, coco: &CoCo<D>, caller: &Caller) -> bool {
    if caller.can_read_all() {
        return true;
    }

    match event {
        CoCoEvent::ClassCreated { .. } | CoCoEvent::RuleCreated { .. } => true,
        CoCoEvent::ObjectCreated { object } => {
            let id = object.id.as_deref().unwrap_or_default();
            match coco.resolve_classes(object.classes.clone()).await {
                Ok(effective) => caller.can_read(id, &effective),
                Err(_) => false,
            }
        }
        CoCoEvent::ClassAddedToObject { object_id, .. } | CoCoEvent::PropertiesUpdated { object_id, .. } | CoCoEvent::ValuesUpdated { object_id, .. } => match coco.get_object_classes(object_id.clone()).await {
            Ok(effective) => caller.can_read(object_id, &effective),
            Err(_) => false,
        },
    }
}

fn effective_classes(direct: &HashSet<String>, ancestors: &HashMap<String, HashSet<String>>) -> HashSet<String> {
    direct.iter().flat_map(|c| ancestors.get(c).into_iter().flat_map(|set| set.iter().cloned())).collect()
}
