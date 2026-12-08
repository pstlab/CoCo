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
use std::convert::Infallible;
use tokio::sync::broadcast::error::RecvError;
use tracing::{error, warn};

#[cfg(feature = "auth")]
mod policy {
    use super::*;
    use crate::{
        model::resolve_hierarchy,
        server::auth::{Access, Claims, Role, Scope},
    };
    use std::collections::{HashMap, HashSet};

    #[derive(Clone)]
    pub(super) struct Caller(Option<Role>);

    impl<S: Send + Sync> FromRequestParts<S> for Caller {
        type Rejection = Infallible;

        async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
            Ok(Self(parts.extensions.get::<Claims>().map(|c| c.role.clone())))
        }
    }

    impl Caller {
        pub(super) fn require_admin(&self) -> Result<(), ServerError> {
            match &self.0 {
                None | Some(Role::Admin) => Ok(()),
                Some(_) => Err(ServerError::Forbidden),
            }
        }

        pub(super) async fn require_create<D: Database>(&self, coco: &CoCo<D>, classes: &HashSet<String>) -> Result<(), ServerError> {
            let Some(role) = &self.0 else { return Ok(()) };
            if role.can_write_all() {
                return Ok(());
            }
            let allowed: HashSet<_> = writable_classes(role).into_iter().collect();
            if allowed.is_empty() {
                return Err(ServerError::Forbidden);
            }
            if classes.iter().all(|c| allowed.contains(c)) {
                return Ok(());
            }
            let map: HashMap<_, _> = coco.get_classes().await?.into_iter().map(|c| (c.name.clone(), c)).collect();
            for class_name in classes {
                if allowed.contains(class_name) {
                    continue;
                }
                let hierarchy = resolve_hierarchy(&HashSet::from([class_name.clone()]), &map)?;
                if !hierarchy.iter().any(|c| allowed.contains(&c.name)) {
                    return Err(ServerError::Forbidden);
                }
            }
            Ok(())
        }

        pub(super) async fn require_read<D: Database>(&self, coco: &CoCo<D>, object: &CoCoObject) -> Result<(), ServerError> {
            let Some(role) = &self.0 else { return Ok(()) };
            let id = object.id.as_deref().unwrap_or_default();
            if role.can_read(id, &object.classes) {
                return Ok(());
            }
            let allowed = readable_classes(role);
            if !allowed.is_empty() && coco.object_has_any_class(id.to_owned(), allowed).await? {
                return Ok(());
            }
            Err(ServerError::Forbidden)
        }

        pub(super) async fn require_write<D: Database>(&self, coco: &CoCo<D>, object_id: &str) -> Result<(), ServerError> {
            let Some(role) = &self.0 else { return Ok(()) };
            if role.can_write(object_id, &HashSet::new()) {
                return Ok(());
            }
            let allowed = writable_classes(role);
            if !allowed.is_empty() && coco.object_has_any_class(object_id.to_owned(), allowed).await? {
                return Ok(());
            }
            Err(ServerError::Forbidden)
        }

        pub(super) async fn filter_readable<D: Database>(&self, coco: &CoCo<D>, objects: &mut Vec<CoCoObject>) -> Result<(), ServerError> {
            let Some(role) = &self.0 else { return Ok(()) };
            if role.is_admin() || matches!(role, Role::User { grants } if grants.iter().any(|g| matches!(g.scope, Scope::AllObjects))) {
                return Ok(());
            }

            let class_map = if !readable_classes(role).is_empty() { Some(coco.get_classes().await?.into_iter().map(|c| (c.name.clone(), c)).collect::<HashMap<_, _>>()) } else { None };

            objects.retain(|obj| {
                let id = obj.id.as_deref().unwrap_or_default();
                if role.can_read(id, &obj.classes) {
                    return true;
                }
                let Some(map) = &class_map else { return false };
                resolve_hierarchy(&obj.classes, map).map(|h| h.into_iter().map(|c| c.name.clone()).collect()).is_ok_and(|effective| role.can_read(id, &effective))
            });
            Ok(())
        }

        pub(super) async fn can_receive<D: Database>(&self, coco: &CoCo<D>, event: &CoCoEvent) -> bool {
            let Some(role) = &self.0 else { return true };
            match event {
                CoCoEvent::ClassCreated { .. } | CoCoEvent::RuleCreated { .. } => true,
                CoCoEvent::ObjectCreated { object } => self.require_read(coco, object).await.is_ok(),
                CoCoEvent::ClassAddedToObject { object_id, .. } | CoCoEvent::PropertiesUpdated { object_id, .. } | CoCoEvent::ValuesUpdated { object_id, .. } => {
                    if role.can_read(object_id, &HashSet::new()) {
                        return true;
                    }
                    let allowed = readable_classes(role);
                    !allowed.is_empty() && coco.object_has_any_class(object_id.clone(), allowed).await.unwrap_or(false)
                }
            }
        }
    }

    fn readable_classes(role: &Role) -> Vec<String> {
        match role {
            Role::Admin => Vec::new(),
            Role::User { grants } => grants
                .iter()
                .filter_map(|g| match &g.scope {
                    Scope::Class(c) => Some(c.clone()),
                    _ => None,
                })
                .collect(),
        }
    }

    fn writable_classes(role: &Role) -> Vec<String> {
        match role {
            Role::Admin => Vec::new(),
            Role::User { grants } => grants
                .iter()
                .filter(|g| g.access == Access::ReadWrite)
                .filter_map(|g| match &g.scope {
                    Scope::Class(c) => Some(c.clone()),
                    _ => None,
                })
                .collect(),
        }
    }
}

#[cfg(not(feature = "auth"))]
mod policy {
    use super::*;
    use std::collections::HashSet;

    #[derive(Clone)]
    pub(super) struct Caller;

    impl<S: Send + Sync> FromRequestParts<S> for Caller {
        type Rejection = Infallible;

        async fn from_request_parts(_parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
            Ok(Self)
        }
    }

    impl Caller {
        pub(super) fn require_admin(&self) -> Result<(), ServerError> {
            Ok(())
        }
        pub(super) async fn require_create<D: Database>(&self, _: &CoCo<D>, _: &HashSet<String>) -> Result<(), ServerError> {
            Ok(())
        }
        pub(super) async fn require_read<D: Database>(&self, _: &CoCo<D>, _: &CoCoObject) -> Result<(), ServerError> {
            Ok(())
        }
        pub(super) async fn require_write<D: Database>(&self, _: &CoCo<D>, _: &str) -> Result<(), ServerError> {
            Ok(())
        }
        pub(super) async fn filter_readable<D: Database>(&self, _: &CoCo<D>, _: &mut Vec<CoCoObject>) -> Result<(), ServerError> {
            Ok(())
        }
        pub(super) async fn can_receive<D: Database>(&self, _: &CoCo<D>, _: &CoCoEvent) -> bool {
            true
        }
    }
}

use policy::Caller;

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

    caller.filter_readable(&coco, &mut objects).await?;
    Ok(Json(objects))
}

async fn create_object<D: Database>(caller: Caller, State(coco): State<CoCo<D>>, Json(raw): Json<JsonValue>) -> Result<(StatusCode, Json<CreatedResponse>), ServerError> {
    let object = coco.parse_object(raw).await?;
    caller.require_create(&coco, &object.classes).await?;
    let id = coco.create_object(object).await?;
    Ok((StatusCode::CREATED, Json(CreatedResponse { id })))
}

async fn get_object<D: Database>(caller: Caller, State(coco): State<CoCo<D>>, Path(id): Path<String>) -> Result<Json<CoCoObject>, ServerError> {
    let object = coco.get_object(id).await?;
    caller.require_read(&coco, &object).await?;
    Ok(Json(object))
}

async fn set_values<D: Database>(caller: Caller, State(coco): State<CoCo<D>>, Path(id): Path<String>, Query(query): Query<SetValuesQuery>, Json(raw): Json<JsonValue>) -> Result<StatusCode, ServerError> {
    caller.require_write(&coco, &id).await?;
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
                        if !caller.can_receive(&coco, &ev).await {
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
