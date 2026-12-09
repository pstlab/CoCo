//! JWT authentication, password hashing, RBAC model, and `/auth` HTTP endpoints.
//!
//! Enabled via the `server` Cargo feature, this module provides the security
//! primitives used by [`crate::server::CoCoServer`]:
//!
//! - **Role-based access control (RBAC)**: [`Role`], [`Grant`], [`Scope`], and
//!   [`Access`] express fine-grained read and read-write permissions across all
//!   objects, specific classes (including subclasses when enforced by
//!   [`crate::server::routes::Caller`]), or individual object IDs.
//! - **User lifecycle**: [`UserStatus`] models approval workflows (`pending` →
//!   `active` / `disabled`), backed by a pluggable [`AuthProvider`] (a default
//!   implementation for MongoDB is available in the `mongodb` submodule when
//!   the `mongodb` feature is enabled).
//! - **JWT tokens**: [`JwtConfig`] issues and verifies HS256 access and refresh
//!   tokens, tagged by token kind so refresh tokens cannot be presented as
//!   access tokens.
//! - **Middleware & helpers**: [`jwt_middleware`] authenticates incoming HTTP
//!   and WebSocket requests, while [`hash_password`] and [`verify_password`]
//!   provide Argon2 password hashing offloaded to Tokio's blocking thread pool.
//!
//! # HTTP Endpoints
//!
//! [`crate::server::CoCoServer`] mounts the authentication router under `/auth`:
//!
//! | Method & Path | Auth | Success | Description |
//! | :--- | :--- | :--- | :--- |
//! | `POST /auth/login` | Public | `200 OK` | Authenticates `{"username", "password"}` for an [`UserStatus::Active`] user and returns access + refresh tokens. |
//! | `POST /auth/refresh` | Public | `200 OK` | Exchanges `{"refresh_token"}` for a fresh token pair after re-checking that the user is still active. |
//! | `POST /auth/register` | Public | `202 Accepted` | Registers a new account (typically created as [`UserStatus::Pending`] for admin approval). |
//! | `GET /auth/users` | Admin | `200 OK` | Lists users, optionally filtered by `?status=pending\|active\|disabled`. |
//! | `PATCH /auth/users/{id}` | Admin | `200 OK` | Updates another user's `status` and/or `role` (self-modification returns `400 Bad Request`). |
//! | `DELETE /auth/users/{id}` | Admin | `204 No Content` | Deletes another user account (self-deletion returns `400 Bad Request`). |
//!
//! # Example
//!
//! ```
//! use coco::server::auth::{Access, Grant, Role, Scope};
//! use std::collections::HashSet;
//!
//! let role = Role::User {
//!     grants: vec![
//!         Grant {
//!             scope: Scope::Class("Sensor".to_owned()),
//!             access: Access::Read,
//!         },
//!         Grant {
//!             scope: Scope::Object("thermostat_1".to_owned()),
//!             access: Access::ReadWrite,
//!         },
//!     ],
//! };
//!
//! let sensor_classes = HashSet::from(["Sensor".to_owned()]);
//! assert!(role.can_read("sensor_42", &sensor_classes));
//! assert!(!role.can_write("sensor_42", &sensor_classes));
//! assert!(role.can_write("thermostat_1", &HashSet::new()));
//! ```

use argon2::{Argon2, PasswordHash, PasswordHasher, PasswordVerifier};
use axum::{
    Extension, Json, Router,
    extract::{Path, Query, Request, State},
    http::{StatusCode, header},
    middleware::{self, Next},
    response::Response,
    routing::{get, patch, post},
};
use jiff::Timestamp;
use jsonwebtoken::{DecodingKey, EncodingKey, Header, Validation, decode, encode};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use tokio::task;

/// MongoDB-backed [`AuthProvider`] implementation.
#[cfg(feature = "mongodb")]
pub mod mongodb;

/// Account lifecycle state of a registered user.
///
/// Only [`UserStatus::Active`] accounts can obtain or refresh JWT tokens;
/// login and refresh attempts for [`UserStatus::Pending`] or
/// [`UserStatus::Disabled`] users fail with `403 Forbidden`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum UserStatus {
    /// Newly registered account awaiting administrator approval.
    Pending,
    /// Approved account allowed to authenticate and call the API.
    Active,
    /// Suspended account blocked from logging in or refreshing tokens.
    Disabled,
}

/// Access level attached to a [`Grant`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Access {
    /// Permits reading matching objects and receiving their WebSocket events.
    Read,
    /// Permits reading, creating, and updating matching objects.
    ReadWrite,
}

/// Resource scope matched by a [`Grant`].
///
/// Serializes as an adjacently tagged JSON object using `"type"` and `"target"`
/// (e.g., `{"type": "all-objects"}`, `{"type": "class", "target": "Sensor"}`, or
/// `{"type": "object", "target": "sensor_1"}`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", content = "target", rename_all = "kebab-case")]
pub enum Scope {
    /// Matches every object in the knowledge base.
    AllObjects,
    /// Matches any object belonging to the named class (or one of its subclasses
    /// when evaluated with class-hierarchy resolution).
    Class(String),
    /// Matches a single object by its exact ID.
    Object(String),
}

impl Scope {
    fn matches(&self, object_id: &str, object_classes: &HashSet<String>) -> bool {
        match self {
            Self::AllObjects => true,
            Self::Class(c) => object_classes.contains(c),
            Self::Object(id) => id == object_id,
        }
    }
}

/// A single RBAC permission pairing a [`Scope`] with an [`Access`] level.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Grant {
    /// Set of objects covered by this grant.
    pub scope: Scope,
    /// Operations permitted on the matched objects.
    pub access: Access,
}

/// Authorization role assigned to a user and embedded inside JWT [`Claims`].
///
/// Serializes as an internally tagged JSON object with `"type"` set to
/// `"admin"` or `"user"`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "kebab-case")]
pub enum Role {
    /// Unrestricted access to schema management, user administration, and all objects.
    Admin,
    /// Scoped access restricted to the explicitly listed [`Grant`]s.
    User {
        /// Permissions granted to this user (defaults to empty, i.e., no object access).
        #[serde(default)]
        grants: Vec<Grant>,
    },
}

impl Role {
    /// Returns `true` if this role is [`Role::Admin`].
    pub fn is_admin(&self) -> bool {
        matches!(self, Self::Admin)
    }

    /// Returns `true` if this role grants read access to `object_id` given its
    /// set of `object_classes`.
    ///
    /// Note that this method checks direct membership in `object_classes`;
    /// callers enforcing inheritance-aware RBAC should pass the resolved class
    /// hierarchy or use [`crate::server::routes::Caller`].
    pub fn can_read(&self, object_id: &str, object_classes: &HashSet<String>) -> bool {
        match self {
            Self::Admin => true,
            Self::User { grants } => grants.iter().any(|g| g.scope.matches(object_id, object_classes)),
        }
    }

    /// Returns `true` if this role grants write access to `object_id` given its
    /// set of `object_classes`.
    pub fn can_write(&self, object_id: &str, object_classes: &HashSet<String>) -> bool {
        match self {
            Self::Admin => true,
            Self::User { grants } => grants.iter().any(|g| g.access == Access::ReadWrite && g.scope.matches(object_id, object_classes)),
        }
    }

    /// Returns `true` if this role can read all objects regardless of class or ID.
    pub fn can_read_all(&self) -> bool {
        match self {
            Self::Admin => true,
            Self::User { grants } => grants.iter().any(|g| matches!(g.scope, Scope::AllObjects)),
        }
    }

    /// Returns `true` if this role can create or modify any object regardless of
    /// class or ID.
    pub fn can_write_all(&self) -> bool {
        match self {
            Self::Admin => true,
            Self::User { grants } => grants.iter().any(|g| g.access == Access::ReadWrite && matches!(g.scope, Scope::AllObjects)),
        }
    }
}

/// Public representation of a user account (excluding credential hashes).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct UserInfo {
    /// Unique user identifier (used as the JWT `sub` claim).
    pub id: String,
    /// Unique login username.
    pub username: String,
    /// Current account lifecycle status.
    pub status: UserStatus,
    /// Assigned authorization role and grants.
    pub role: Role,
}

/// Partial administrative update applied to an existing user via
/// `PATCH /auth/users/{id}`.
#[derive(Clone, Debug, Deserialize)]
pub struct UserUpdate {
    /// Optional replacement for the user's [`UserStatus`].
    pub status: Option<UserStatus>,
    /// Optional replacement for the user's [`Role`].
    pub role: Option<Role>,
}

/// Pluggable user-store and credential-verification backend for
/// [`crate::server::CoCoServer`].
///
/// Implementations return HTTP [`StatusCode`] errors directly (for example,
/// `401 Unauthorized` on bad credentials, `404 Not Found` for unknown user IDs,
/// or `409 Conflict` when registering an existing username).
pub trait AuthProvider: Clone + Send + Sync + 'static {
    /// Verifies `username` and `password`, returning the matching [`UserInfo`]
    /// on success or `StatusCode::UNAUTHORIZED` if invalid.
    fn authenticate(&self, username: &str, password: &str) -> impl Future<Output = Result<UserInfo, StatusCode>> + Send;

    /// Fetches a user by `user_id` (used during token refresh to re-validate
    /// current status and role).
    fn get_user(&self, user_id: &str) -> impl Future<Output = Result<UserInfo, StatusCode>> + Send;

    /// Registers a new account with `username` and `password`.
    ///
    /// Implementations should hash `password` (e.g., via [`hash_password`]) and
    /// typically initialize the account as [`UserStatus::Pending`] with an
    /// empty [`Role::User`] grant list.
    fn register(&self, username: &str, password: &str) -> impl Future<Output = Result<UserInfo, StatusCode>> + Send;

    /// Lists user accounts, optionally filtered to a single [`UserStatus`].
    fn list_users(&self, status: Option<UserStatus>) -> impl Future<Output = Result<Vec<UserInfo>, StatusCode>> + Send;

    /// Applies `update` to the account identified by `user_id` and returns the
    /// updated [`UserInfo`].
    fn update_user(&self, user_id: &str, update: UserUpdate) -> impl Future<Output = Result<UserInfo, StatusCode>> + Send;

    /// Permanently deletes the account identified by `user_id`.
    fn delete_user(&self, user_id: &str) -> impl Future<Output = Result<(), StatusCode>> + Send;
}

/// Discriminator embedded in JWT payloads to prevent refresh tokens from being
/// accepted as access tokens (and vice versa).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum TokenKind {
    Access,
    Refresh,
}

/// Decoded JWT access-token payload inserted into request extensions by
/// [`jwt_middleware`].
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Claims {
    /// Subject (authenticated user ID).
    pub sub: String,
    /// Username of the authenticated user (for convenience).
    pub username: String,
    /// Authorization [`Role`] snapshotted when the access token was issued.
    pub role: Role,
    /// Issued-at Unix timestamp in seconds.
    pub iat: i64,
    /// Expiration Unix timestamp in seconds.
    pub exp: i64,
    kind: TokenKind,
}

#[derive(Debug, Serialize, Deserialize)]
struct RefreshClaims {
    sub: String,
    iat: i64,
    exp: i64,
    kind: TokenKind,
}

/// Cryptographic signing configuration and lifetimes for JWT access and refresh
/// tokens.
#[derive(Clone)]
pub struct JwtConfig {
    encoding_key: EncodingKey,
    decoding_key: DecodingKey,
    /// Lifetime of newly issued access tokens, in seconds.
    pub access_ttl_seconds: i64,
    /// Lifetime of newly issued refresh tokens, in seconds.
    pub refresh_ttl_seconds: i64,
}

impl JwtConfig {
    /// Builds a symmetric HS256 [`JwtConfig`] from a shared `secret` byte slice
    /// and token lifetimes (in seconds).
    ///
    /// # Errors
    ///
    /// Returns a [`jsonwebtoken::errors::Error`] if the secret cannot be used
    /// to construct the encoding or decoding key.
    pub fn from_secret(secret: &[u8], access_ttl_seconds: i64, refresh_ttl_seconds: i64) -> Result<Self, jsonwebtoken::errors::Error> {
        Ok(Self {
            encoding_key: EncodingKey::from_secret(secret)?,
            decoding_key: DecodingKey::from_secret(secret)?,
            access_ttl_seconds,
            refresh_ttl_seconds,
        })
    }

    /// Signs a new JWT access token containing `user.id` and `user.role`.
    ///
    /// # Errors
    ///
    /// Returns `StatusCode::INTERNAL_SERVER_ERROR` if JWT encoding fails.
    pub fn issue_access_token(&self, user: &UserInfo) -> Result<String, StatusCode> {
        let now = Timestamp::now().as_second();
        let claims = Claims {
            sub: user.id.clone(),
            username: user.username.clone(),
            role: user.role.clone(),
            iat: now,
            exp: now + self.access_ttl_seconds,
            kind: TokenKind::Access,
        };
        encode(&Header::default(), &claims, &self.encoding_key).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
    }

    /// Signs a new JWT refresh token bound to `user_id`.
    ///
    /// # Errors
    ///
    /// Returns `StatusCode::INTERNAL_SERVER_ERROR` if JWT encoding fails.
    pub fn issue_refresh_token(&self, user_id: &str) -> Result<String, StatusCode> {
        let now = Timestamp::now().as_second();
        let claims = RefreshClaims {
            sub: user_id.to_owned(),
            iat: now,
            exp: now + self.refresh_ttl_seconds,
            kind: TokenKind::Refresh,
        };
        encode(&Header::default(), &claims, &self.encoding_key).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
    }

    /// Verifies signature, expiration, and token kind for an access token,
    /// returning its decoded [`Claims`].
    ///
    /// # Errors
    ///
    /// Returns `StatusCode::UNAUTHORIZED` if the token is malformed, expired,
    /// signed with a different key, or is a refresh token rather than an access
    /// token.
    pub fn verify_access_token(&self, token: &str) -> Result<Claims, StatusCode> {
        let claims = decode::<Claims>(token, &self.decoding_key, &Validation::default()).map(|data| data.claims).map_err(|_| StatusCode::UNAUTHORIZED)?;

        if claims.kind != TokenKind::Access {
            return Err(StatusCode::UNAUTHORIZED);
        }
        Ok(claims)
    }

    fn verify_refresh_token(&self, token: &str) -> Result<RefreshClaims, StatusCode> {
        let claims = decode::<RefreshClaims>(token, &self.decoding_key, &Validation::default()).map(|data| data.claims).map_err(|_| StatusCode::UNAUTHORIZED)?;

        if claims.kind != TokenKind::Refresh {
            return Err(StatusCode::UNAUTHORIZED);
        }
        Ok(claims)
    }
}

#[derive(Clone)]
struct AuthState<A> {
    provider: A,
    jwt: JwtConfig,
}

#[derive(Deserialize)]
struct Credentials {
    username: String,
    password: String,
}

#[derive(Deserialize)]
struct RefreshRequest {
    refresh_token: String,
}

#[derive(Serialize)]
struct TokenResponse {
    access_token: String,
    refresh_token: String,
    token_type: &'static str,
    expires_in: i64,
}

#[derive(Deserialize)]
struct ListUsersQuery {
    status: Option<UserStatus>,
}

/// Builds the `/auth` sub-router combining public login/refresh/register routes
/// with admin-only user-management routes protected by [`jwt_middleware`].
pub(super) fn auth_routes<A: AuthProvider>(provider: A, jwt: JwtConfig) -> Router {
    let state = AuthState { provider, jwt: jwt.clone() };

    let public = Router::new().route("/login", post(login::<A>)).route("/refresh", post(refresh::<A>)).route("/register", post(register::<A>)).with_state(state.clone());

    let admin = Router::new().route("/users", get(list_users::<A>)).route("/users/{id}", patch(update_user::<A>).delete(delete_user::<A>)).with_state(state).route_layer(middleware::from_fn_with_state(jwt, jwt_middleware));

    public.merge(admin)
}

async fn login<A: AuthProvider>(State(state): State<AuthState<A>>, Json(creds): Json<Credentials>) -> Result<Json<TokenResponse>, StatusCode> {
    let user = state.provider.authenticate(&creds.username, &creds.password).await?;
    if user.status != UserStatus::Active {
        return Err(StatusCode::FORBIDDEN);
    }
    issue_token_response(&state.jwt, &user)
}

async fn refresh<A: AuthProvider>(State(state): State<AuthState<A>>, Json(payload): Json<RefreshRequest>) -> Result<Json<TokenResponse>, StatusCode> {
    let claims = state.jwt.verify_refresh_token(&payload.refresh_token)?;
    let user = state.provider.get_user(&claims.sub).await?;
    if user.status != UserStatus::Active {
        return Err(StatusCode::FORBIDDEN);
    }
    issue_token_response(&state.jwt, &user)
}

async fn register<A: AuthProvider>(State(state): State<AuthState<A>>, Json(creds): Json<Credentials>) -> Result<(StatusCode, Json<UserInfo>), StatusCode> {
    if creds.username.trim().is_empty() || creds.password.is_empty() {
        return Err(StatusCode::BAD_REQUEST);
    }
    let user = state.provider.register(creds.username.trim(), &creds.password).await?;
    Ok((StatusCode::ACCEPTED, Json(user)))
}

async fn list_users<A: AuthProvider>(Extension(claims): Extension<Claims>, State(state): State<AuthState<A>>, Query(query): Query<ListUsersQuery>) -> Result<Json<Vec<UserInfo>>, StatusCode> {
    if !claims.role.is_admin() {
        return Err(StatusCode::FORBIDDEN);
    }
    Ok(Json(state.provider.list_users(query.status).await?))
}

async fn update_user<A: AuthProvider>(Extension(claims): Extension<Claims>, State(state): State<AuthState<A>>, Path(id): Path<String>, Json(update): Json<UserUpdate>) -> Result<Json<UserInfo>, StatusCode> {
    if !claims.role.is_admin() {
        return Err(StatusCode::FORBIDDEN);
    }
    if claims.sub == id {
        return Err(StatusCode::BAD_REQUEST);
    }
    Ok(Json(state.provider.update_user(&id, update).await?))
}

async fn delete_user<A: AuthProvider>(Extension(claims): Extension<Claims>, State(state): State<AuthState<A>>, Path(id): Path<String>) -> Result<StatusCode, StatusCode> {
    if !claims.role.is_admin() {
        return Err(StatusCode::FORBIDDEN);
    }
    if claims.sub == id {
        return Err(StatusCode::BAD_REQUEST);
    }
    state.provider.delete_user(&id).await?;
    Ok(StatusCode::NO_CONTENT)
}

fn issue_token_response(jwt: &JwtConfig, user: &UserInfo) -> Result<Json<TokenResponse>, StatusCode> {
    Ok(Json(TokenResponse {
        access_token: jwt.issue_access_token(user)?,
        refresh_token: jwt.issue_refresh_token(&user.id)?,
        token_type: "Bearer",
        expires_in: jwt.access_ttl_seconds,
    }))
}

/// Axum middleware that authenticates requests using a JWT access token and
/// inserts the verified [`Claims`] into the request extensions.
///
/// Tokens are read from the `Authorization: Bearer <token>` header. For
/// WebSocket upgrade requests (`Upgrade: websocket`), where browser clients
/// cannot set custom authorization headers, the middleware also falls back to a
/// `?token=<token>` query parameter.
///
/// # Errors
///
/// Returns `StatusCode::UNAUTHORIZED` if no token is present or if
/// [`JwtConfig::verify_access_token`] rejects it.
pub async fn jwt_middleware(State(jwt): State<JwtConfig>, mut req: Request, next: Next) -> Result<Response, StatusCode> {
    let token = extract_bearer_token(&req).or_else(|| is_websocket_upgrade(&req).then(|| extract_query_token(&req)).flatten()).ok_or(StatusCode::UNAUTHORIZED)?;

    let claims = jwt.verify_access_token(token)?;
    req.extensions_mut().insert(claims);
    Ok(next.run(req).await)
}

fn extract_bearer_token(req: &Request) -> Option<&str> {
    req.headers().get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()).and_then(|s| s.strip_prefix("Bearer ")).filter(|t| !t.is_empty())
}

fn is_websocket_upgrade(req: &Request) -> bool {
    req.headers().get(header::UPGRADE).and_then(|v| v.to_str().ok()).is_some_and(|v| v.eq_ignore_ascii_case("websocket"))
}

fn extract_query_token(req: &Request) -> Option<&str> {
    req.uri().query()?.split('&').find_map(|pair| pair.strip_prefix("token=")).filter(|t| !t.is_empty())
}

/// Hashes a plaintext `password` into a PHC-formatted Argon2 string on Tokio's
/// blocking thread pool.
///
/// Intended as a reusable helper for custom [`AuthProvider`] implementations.
///
/// # Errors
///
/// Returns an error message if Argon2 hashing fails or the blocking task fails
/// to join.
pub async fn hash_password(password: String) -> Result<String, String> {
    task::spawn_blocking(move || Argon2::default().hash_password(password.as_bytes()).map(|h| h.to_string()).map_err(|e| e.to_string())).await.map_err(|e| e.to_string())?
}

/// Verifies a plaintext `password` against a PHC-formatted Argon2 `hash` on
/// Tokio's blocking thread pool.
///
/// Returns `Ok(false)` if `hash` is malformed or does not match `password`.
///
/// # Errors
///
/// Returns `StatusCode::INTERNAL_SERVER_ERROR` if the blocking verification
/// task fails to join.
pub async fn verify_password(password: String, hash: String) -> Result<bool, StatusCode> {
    task::spawn_blocking(move || {
        let Ok(parsed) = PasswordHash::new(&hash) else {
            return false;
        };
        Argon2::default().verify_password(password.as_bytes(), &parsed).is_ok()
    })
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
}
