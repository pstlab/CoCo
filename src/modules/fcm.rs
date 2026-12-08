//! Firebase Cloud Messaging (FCM) push-notification module for [`CoCo`].
//!
//! Enabled via the `fcm` Cargo feature, this module integrates Google's FCM HTTP
//! v1 API with a [`CoCo`] knowledge base so that CLIPS rules can trigger push
//! notifications directly to devices associated with a CoCo object.
//!
//! # CLIPS UDF
//!
//! Calling [`CoCo::with_module`] registers the `send-message` user-defined
//! function in the CLIPS environment:
//!
//! ```text
//! (send-message <object-id> <title> <message>)
//! ```
//!
//! - `<object-id>` (`SYMBOL`): identifier of the target CoCo object.
//! - `<title>` (`STRING`): notification title.
//! - `<message>` (`STRING`): notification body.
//!
//! Delivery runs asynchronously on the Tokio runtime: tokens are loaded from
//! the configured [`FcmTokenStore`], an OAuth 2.0 bearer token is obtained from
//! the Google service account key, and each registered device is notified.
//! Tokens rejected by FCM with HTTP `404` and `"UNREGISTERED"` are removed from
//! the store automatically.
//!
//! ```clips
//! (defrule alert-high-temperature
//!     (Sensor_temperature (id ?id) (value ?t&:(> ?t 30.0)))
//!     =>
//!     (send-message ?id "Temperature Alert" "Sensor reading exceeded 30°C"))
//! ```
//!
//! # HTTP Endpoints
//!
//! When the `server` feature is also enabled, [`FcmModule::router`] provides
//! protected HTTP endpoints to register and unregister device tokens under the
//! standard hierarchical RBAC checks:
//!
//! | Method & Path | Body | Success | Description |
//! | :--- | :--- | :--- | :--- |
//! | `POST /tokens/{id}` | `{"token": "..."}` | `204 No Content` | Associates an FCM device token with object `{id}`. |
//! | `DELETE /tokens/{id}` | `{"token": "..."}` | `204 No Content` | Removes an FCM device token from object `{id}`. |
//!
//! # Example
//!
//! ```no_run
//! use coco::{
//!     CoCo, CoCoError,
//!     db::Database,
//!     modules::fcm::{FcmModule, FcmTokenStore},
//! };
//!
//! async fn attach_fcm<D: Database, S: FcmTokenStore>(
//!     coco: CoCo<D>,
//!     store: S,
//! ) -> Result<CoCo<D>, CoCoError> {
//!     let fcm = FcmModule::new("my-firebase-project", "/path/to/service-account.json", store);
//!     coco.with_module(fcm).await
//! }
//! ```

use crate::{
    CoCo, CoCoError,
    db::{Database, DatabaseError},
    modules::CoCoModule,
};
use clips::{ClipsValue, Type};
use reqwest::{Client, StatusCode};
use serde_json::json;
use std::{env, fmt, path::PathBuf, sync::Arc};
use tokio::runtime::Handle;
use tracing::{error, trace, warn};
use yup_oauth2::{ServiceAccountAuthenticator, read_service_account_key};

/// Persistent storage backend for FCM device registration tokens.
///
/// Tokens are indexed by CoCo object ID, allowing a single object to notify
/// multiple registered client devices. When the `mongodb` feature is enabled,
/// a default implementation is provided for `MongoDB` backed by the
/// `"fcm_tokens"` collection.
pub trait FcmTokenStore: Clone + Send + Sync + 'static {
    /// Associates `token` with `object_id`, ignoring duplicates.
    fn add_token(&self, object_id: &str, token: &str) -> impl Future<Output = Result<(), DatabaseError>> + Send;

    /// Removes `token` from the set associated with `object_id`.
    fn remove_token(&self, object_id: &str, token: &str) -> impl Future<Output = Result<(), DatabaseError>> + Send;

    /// Returns all FCM registration tokens currently associated with `object_id`.
    ///
    /// Returns an empty `Vec` if no tokens have been registered for the object.
    fn get_tokens(&self, object_id: &str) -> impl Future<Output = Result<Vec<String>, DatabaseError>> + Send;
}

#[cfg(feature = "mongodb")]
impl FcmTokenStore for crate::db::mongodb::MongoDB {
    async fn add_token(&self, object_id: &str, token: &str) -> Result<(), DatabaseError> {
        use mongodb::bson::{Document, doc};

        self.database().collection::<Document>("fcm_tokens").update_one(doc! { "_id": object_id }, doc! { "$addToSet": { "tokens": token } }).upsert(true).await?;
        Ok(())
    }

    async fn remove_token(&self, object_id: &str, token: &str) -> Result<(), DatabaseError> {
        use mongodb::bson::{Document, doc};

        self.database().collection::<Document>("fcm_tokens").update_one(doc! { "_id": object_id }, doc! { "$pull": { "tokens": token } }).await?;
        Ok(())
    }

    async fn get_tokens(&self, object_id: &str) -> Result<Vec<String>, DatabaseError> {
        use mongodb::bson::{Document, doc};

        let Some(doc) = self.database().collection::<Document>("fcm_tokens").find_one(doc! { "_id": object_id }).await? else {
            return Ok(Vec::new());
        };

        let tokens = doc.get_array("tokens").map(|arr| arr.iter().filter_map(|v| v.as_str().map(str::to_owned)).collect()).unwrap_or_default();
        Ok(tokens)
    }
}

/// Configuration and runtime bridge for sending Firebase Cloud Messaging push
/// notifications from [`CoCo`] rules.
///
/// Construct an instance with [`FcmModule::new`] or [`FcmModule::from_env`],
/// register the `send-message` CLIPS UDF via [`CoCo::with_module`], and
/// optionally mount [`FcmModule::router`] on the HTTP server to expose token
/// management endpoints.
#[derive(Clone)]
pub struct FcmModule<S> {
    project_id: String,
    credentials_path: PathBuf,
    store: S,
}

impl<S: FcmTokenStore> FcmModule<S> {
    /// Creates a new FCM module for the given Firebase `project_id`, Google
    /// service account JSON `credentials_path`, and token `store`.
    pub fn new(project_id: impl Into<String>, credentials_path: impl Into<PathBuf>, store: S) -> Self {
        Self { project_id: project_id.into(), credentials_path: credentials_path.into(), store }
    }

    /// Builds an [`FcmModule`] from environment variables.
    ///
    /// | Variable | Required | Description |
    /// | :--- | :--- | :--- |
    /// | `FCM_PROJECT_ID` | Yes | Firebase / Google Cloud project ID. |
    /// | `GOOGLE_APPLICATION_CREDENTIALS` | Yes | Path to the service account JSON key file. |
    ///
    /// # Errors
    ///
    /// Returns [`CoCoError::Module`] if either environment variable is unset.
    pub fn from_env(store: S) -> Result<Self, CoCoError> {
        let project_id = env::var("FCM_PROJECT_ID").map_err(|_| CoCoError::Module("FCM_PROJECT_ID environment variable is not set".to_owned()))?;
        let credentials_path = env::var("GOOGLE_APPLICATION_CREDENTIALS").map_err(|_| CoCoError::Module("GOOGLE_APPLICATION_CREDENTIALS environment variable is not set".to_owned()))?;
        Ok(Self::new(project_id, credentials_path, store))
    }

    /// Builds an Axum [`axum::Router`] exposing `POST /tokens/{id}` and
    /// `DELETE /tokens/{id}` for managing device tokens.
    ///
    /// Mount this router using [`crate::server::CoCoServer::nest_protected`]
    /// (for example at `"/fcm"`) so that JWT authentication is enforced. Both
    /// endpoints verify that the target object exists and that the caller has
    /// read permission on it.
    #[cfg(feature = "server")]
    pub fn router<D: Database>(&self, coco: CoCo<D>) -> axum::Router {
        http::router(coco, self.store.clone())
    }
}

impl<D: Database, S: FcmTokenStore> CoCoModule<D> for FcmModule<S> {
    /// Loads the Google service account credentials, initializes the OAuth 2.0
    /// authenticator, and registers the `send-message` CLIPS UDF on `coco`.
    ///
    /// # Errors
    ///
    /// Returns [`CoCoError::Module`] if reading the service account key or
    /// building the authenticator fails, or [`CoCoError::KnowledgeBase`] if
    /// registering the CLIPS UDF fails.
    async fn init(self, coco: CoCo<D>) -> Result<(), CoCoError> {
        let key = read_service_account_key(&self.credentials_path).await.map_err(|e| CoCoError::Module(format!("Failed to read service account key from '{}': {e}", self.credentials_path.display())))?;

        let auth = ServiceAccountAuthenticator::builder(key).build().await.map_err(|e| CoCoError::Module(format!("Failed to create FCM authenticator: {e}")))?;

        let url = format!("https://fcm.googleapis.com/v1/projects/{}/messages:send", self.project_id);
        let client = Client::new();
        let store = self.store;
        let shared_auth = Arc::new(auth);
        let handle = Handle::current();

        coco.add_udf("send-message", vec![Type::VOID], 3, 3, vec![vec![Type::SYMBOL], vec![Type::STRING], vec![Type::STRING]], move |_env, ctx| {
            let Some(ClipsValue::Symbol(object_id)) = ctx.get_next_argument(Type::SYMBOL) else {
                error!("Expected symbol for object ID argument in send-message UDF");
                ctx.throw_error();
                return ClipsValue::Void();
            };
            let Some(ClipsValue::String(title)) = ctx.get_next_argument(Type::STRING) else {
                error!("Expected string for title argument in send-message UDF");
                ctx.throw_error();
                return ClipsValue::Void();
            };
            let Some(ClipsValue::String(message)) = ctx.get_next_argument(Type::STRING) else {
                error!("Expected string for message argument in send-message UDF");
                ctx.throw_error();
                return ClipsValue::Void();
            };

            let store = store.clone();
            let client = client.clone();
            let url = url.clone();
            let auth = Arc::clone(&shared_auth);

            handle.spawn(async move {
                let tokens = match store.get_tokens(&object_id).await {
                    Ok(t) => t,
                    Err(e) => {
                        warn!("Failed to load FCM tokens for '{object_id}': {e}");
                        return;
                    }
                };
                if tokens.is_empty() {
                    trace!("No FCM tokens registered for '{object_id}'");
                    return;
                }

                let access_token = match auth.token(&["https://www.googleapis.com/auth/firebase.messaging"]).await {
                    Ok(token) => match token.token() {
                        Some(t) => t.to_owned(),
                        None => {
                            warn!("OAuth2 response missing FCM access token");
                            return;
                        }
                    },
                    Err(e) => {
                        warn!("Failed to fetch FCM access token: {e}");
                        return;
                    }
                };

                for token in tokens {
                    if let Err(e) = send_message(&client, &url, &access_token, &token, &title, &message).await {
                        if e.unregistered {
                            warn!("Removing unregistered FCM token for '{object_id}': {e}");
                            if let Err(rem_err) = store.remove_token(&object_id, &token).await {
                                warn!("Failed to remove stale FCM token for '{object_id}': {rem_err}");
                            }
                        } else {
                            warn!("FCM send failed for '{object_id}': {e}");
                        }
                    }
                }
            });

            ClipsValue::Void()
        })
        .await?;

        Ok(())
    }
}

/// Error returned when a single FCM HTTP v1 delivery attempt fails.
struct FcmError {
    message: String,
    /// `true` when FCM explicitly indicates the target registration token is no
    /// longer valid and should be pruned from storage.
    unregistered: bool,
}

impl fmt::Display for FcmError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

/// Sends a single notification payload via the FCM HTTP v1 API.
async fn send_message(client: &Client, url: &str, access_token: &str, token: &str, title: &str, message: &str) -> Result<(), FcmError> {
    let payload = json!({
        "message": {
            "token": token,
            "notification": {
                "title": title,
                "body": message,
            }
        }
    });

    let response = client.post(url).bearer_auth(access_token).json(&payload).send().await.map_err(|e| FcmError { message: e.to_string(), unregistered: false })?;

    if response.status().is_success() {
        return Ok(());
    }

    let status = response.status();
    let body = response.text().await.unwrap_or_default();
    Err(FcmError {
        message: format!("FCM returned status {status}"),
        unregistered: status == StatusCode::NOT_FOUND && body.contains("\"UNREGISTERED\""),
    })
}

#[cfg(feature = "server")]
mod http {
    use super::*;
    use crate::server::{ServerError, routes::Caller};
    use axum::{
        Json, Router,
        extract::{Path, State},
        http::StatusCode as HttpStatus,
        routing::post,
    };
    use serde::Deserialize;

    #[derive(Clone)]
    struct FcmState<D, S> {
        coco: CoCo<D>,
        store: S,
    }

    #[derive(Deserialize)]
    struct TokenPayload {
        token: String,
    }

    pub(super) fn router<D: Database, S: FcmTokenStore>(coco: CoCo<D>, store: S) -> Router {
        Router::new().route("/tokens/{id}", post(add_token::<D, S>).delete(remove_token::<D, S>)).with_state(FcmState { coco, store })
    }

    async fn add_token<D: Database, S: FcmTokenStore>(caller: Caller, State(state): State<FcmState<D, S>>, Path(id): Path<String>, Json(payload): Json<TokenPayload>) -> Result<HttpStatus, ServerError> {
        let token = payload.token.trim();
        if token.is_empty() {
            return Err(CoCoError::InvalidValue("FCM token cannot be empty".to_owned()).into());
        }

        let object = state.coco.get_object(id.clone()).await?;
        caller.require_read(&state.coco, &object).await?;

        state.store.add_token(&id, token).await.map_err(CoCoError::from)?;
        Ok(HttpStatus::NO_CONTENT)
    }

    async fn remove_token<D: Database, S: FcmTokenStore>(caller: Caller, State(state): State<FcmState<D, S>>, Path(id): Path<String>, Json(payload): Json<TokenPayload>) -> Result<HttpStatus, ServerError> {
        let token = payload.token.trim();
        if token.is_empty() {
            return Err(CoCoError::InvalidValue("FCM token cannot be empty".to_owned()).into());
        }

        let object = state.coco.get_object(id.clone()).await?;
        caller.require_read(&state.coco, &object).await?;

        state.store.remove_token(&id, token).await.map_err(CoCoError::from)?;
        Ok(HttpStatus::NO_CONTENT)
    }
}
