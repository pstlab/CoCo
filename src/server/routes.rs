use axum::{
    Json, Router,
    extract::{FromRef, Path, Query, State},
    routing::{get, patch},
};
use serde::Deserialize;

#[derive(Deserialize)]
pub struct ObjectsQuery {
    pub classes: Option<String>,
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
}

async fn get_objects<D: Database>(State(coco): State<CoCo<D>>, Query(query): Query<ObjectsQuery>) -> Result<Json<Vec<CoCoObject>>, CoCoError> {
    let class_names: Vec<String> = query.classes.into_iter().flat_map(|s| s.split(',').map(str::trim).filter(|c| !c.is_empty()).map(str::to_owned).collect::<Vec<_>>()).collect();

    let objects = if class_names.is_empty() { coco.get_objects().await? } else { coco.get_objects_by_classes(class_names).await? };

    Ok(Json(objects))
}
