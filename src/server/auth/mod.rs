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

#[cfg(feature = "mongodb")]
pub mod mongodb;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum UserStatus {
    Pending,
    Active,
    Disabled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Access {
    Read,
    ReadWrite,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", content = "target", rename_all = "kebab-case")]
pub enum Scope {
    AllObjects,
    Class(String),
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

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Grant {
    pub scope: Scope,
    pub access: Access,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "kebab-case")]
pub enum Role {
    Admin,
    User {
        #[serde(default)]
        grants: Vec<Grant>,
    },
}

impl Role {
    pub fn is_admin(&self) -> bool {
        matches!(self, Self::Admin)
    }

    pub fn can_read(&self, object_id: &str, object_classes: &HashSet<String>) -> bool {
        match self {
            Self::Admin => true,
            Self::User { grants } => grants.iter().any(|g| g.scope.matches(object_id, object_classes)),
        }
    }

    pub fn can_write(&self, object_id: &str, object_classes: &HashSet<String>) -> bool {
        match self {
            Self::Admin => true,
            Self::User { grants } => grants.iter().any(|g| g.access == Access::ReadWrite && g.scope.matches(object_id, object_classes)),
        }
    }

    pub fn can_read_all(&self) -> bool {
        match self {
            Self::Admin => true,
            Self::User { grants } => grants.iter().any(|g| matches!(g.scope, Scope::AllObjects)),
        }
    }

    pub fn can_write_all(&self) -> bool {
        match self {
            Self::Admin => true,
            Self::User { grants } => grants.iter().any(|g| g.access == Access::ReadWrite && matches!(g.scope, Scope::AllObjects)),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct UserInfo {
    pub id: String,
    pub username: String,
    pub status: UserStatus,
    pub role: Role,
}

#[derive(Clone, Debug, Deserialize)]
pub struct UserUpdate {
    pub status: Option<UserStatus>,
    pub role: Option<Role>,
}

pub trait AuthProvider: Clone + Send + Sync + 'static {
    fn authenticate(&self, username: &str, password: &str) -> impl Future<Output = Result<UserInfo, StatusCode>> + Send;
    fn get_user(&self, user_id: &str) -> impl Future<Output = Result<UserInfo, StatusCode>> + Send;
    fn register(&self, username: &str, password: &str) -> impl Future<Output = Result<UserInfo, StatusCode>> + Send;
    fn list_users(&self, status: Option<UserStatus>) -> impl Future<Output = Result<Vec<UserInfo>, StatusCode>> + Send;
    fn update_user(&self, user_id: &str, update: UserUpdate) -> impl Future<Output = Result<UserInfo, StatusCode>> + Send;
    fn delete_user(&self, user_id: &str) -> impl Future<Output = Result<(), StatusCode>> + Send;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum TokenKind {
    Access,
    Refresh,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Claims {
    pub sub: String,
    pub role: Role,
    pub iat: i64,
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

#[derive(Clone)]
pub struct JwtConfig {
    encoding_key: EncodingKey,
    decoding_key: DecodingKey,
    pub access_ttl_seconds: i64,
    pub refresh_ttl_seconds: i64,
}

impl JwtConfig {
    pub fn from_secret(secret: &[u8], access_ttl_seconds: i64, refresh_ttl_seconds: i64) -> Result<Self, jsonwebtoken::errors::Error> {
        Ok(Self {
            encoding_key: EncodingKey::from_secret(secret)?,
            decoding_key: DecodingKey::from_secret(secret)?,
            access_ttl_seconds,
            refresh_ttl_seconds,
        })
    }

    pub fn issue_access_token(&self, user: &UserInfo) -> Result<String, StatusCode> {
        let now = Timestamp::now().as_second();
        let claims = Claims {
            sub: user.id.clone(),
            role: user.role.clone(),
            iat: now,
            exp: now + self.access_ttl_seconds,
            kind: TokenKind::Access,
        };
        encode(&Header::default(), &claims, &self.encoding_key).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
    }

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

pub async fn hash_password(password: String) -> Result<String, String> {
    task::spawn_blocking(move || Argon2::default().hash_password(password.as_bytes()).map(|h| h.to_string()).map_err(|e| e.to_string())).await.map_err(|e| e.to_string())?
}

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
