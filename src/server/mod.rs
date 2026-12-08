//! Authenticated Axum HTTP and WebSocket server for [`CoCo`].
//!
//! Enabled via the `server` Cargo feature, this module exposes a [`CoCo`]
//! instance over HTTP and WebSockets with mandatory JWT authentication and
//! hierarchical role-based access control (RBAC).
//!
//! # Route Layout
//!
//! [`CoCoServer`] splits all routes into two partitions:
//!
//! - **Public routes**: mounted without JWT verification. By default this
//!   includes the authentication endpoints nested under `/auth`
//!   (see [`auth`]). Additional unauthenticated endpoints (such as
//!   `/health` probes or static frontend assets) can be attached with
//!   [`CoCoServer::merge_public`] and [`CoCoServer::nest_public`].
//! - **Protected routes**: wrapped in [`auth::jwt_middleware`] before serving.
//!   By default this includes all CoCo REST and WebSocket endpoints from
//!   [`routes`]. Extension module routers (such as FCM token
//!   management) can be attached with [`CoCoServer::merge_protected`] and
//!   [`CoCoServer::nest_protected`].
//!
//! # Transport Security
//!
//! [`CoCoServer::serve`] binds a plain TCP listener. Because credentials and
//! bearer tokens are transmitted over HTTP/WebSocket, terminate TLS in front of
//! the server (for example with Nginx or Caddy) or extract the [`Router`] via
//! [`CoCoServer::into_router`] and serve it with a TLS-capable Axum runner.
//!
//! # Example
//!
//! ```no_run
//! use axum::{Router, routing::get};
//! use coco::{
//!     CoCo,
//!     db::Database,
//!     server::{
//!         CoCoServer,
//!         auth::{AuthProvider, JwtConfig},
//!     },
//! };
//! use std::io;
//!
//! async fn start_server<D: Database, A: AuthProvider>(
//!     coco: CoCo<D>,
//!     auth: A,
//!     jwt: JwtConfig,
//! ) -> io::Result<()> {
//!     let health = Router::new().route("/health", get(|| async { "ok" }));
//!
//!     CoCoServer::new(coco, auth, jwt)
//!         .merge_public(health)
//!         .serve("0.0.0.0:8080")
//!         .await
//! }
//! ```

use crate::{CoCo, db::Database};
use auth::{AuthProvider, JwtConfig};
use axum::{Router, middleware};
use std::io;
use tokio::net::{TcpListener, ToSocketAddrs};
use tracing::info;

pub mod auth;
mod error;
pub mod routes;

pub use error::ServerError;

/// Builder and runtime wrapper for serving a [`CoCo`] instance over HTTP and WebSockets.
///
/// Always enforces JWT authentication on all CoCo API routes and on any custom
/// routes added via [`CoCoServer::merge_protected`] or
/// [`CoCoServer::nest_protected`].
pub struct CoCoServer {
    public_routes: Router,
    protected_routes: Router,
    jwt: JwtConfig,
}

impl CoCoServer {
    /// Creates a new [`CoCoServer`] exposing the core CoCo API behind JWT
    /// authentication and the login/refresh/user-management endpoints under `/auth`.
    pub fn new<D: Database, A: AuthProvider>(coco: CoCo<D>, auth_provider: A, jwt: JwtConfig) -> Self {
        let auth_routes = auth::auth_routes(auth_provider, jwt.clone());
        Self {
            public_routes: Router::new().nest("/auth", auth_routes),
            protected_routes: routes::coco_routes::<CoCo<D>, D>().with_state(coco),
            jwt,
        }
    }

    /// Merges an unauthenticated [`Router`] directly into the server's public
    /// routes.
    ///
    /// Useful for top-level infrastructure endpoints such as `/health` or
    /// static assets. Routes merged here bypass [`auth::jwt_middleware`].
    pub fn merge_public(mut self, router: Router) -> Self {
        self.public_routes = self.public_routes.merge(router);
        self
    }

    /// Nests an unauthenticated [`Router`] under `path` on the server's public
    /// routes.
    ///
    /// Routes nested here bypass [`auth::jwt_middleware`].
    pub fn nest_public(mut self, path: &str, router: Router) -> Self {
        self.public_routes = self.public_routes.nest(path, router);
        self
    }

    /// Merges a [`Router`] into the server's JWT-protected routes.
    ///
    /// Handlers in `router` can extract [`routes::Caller`] or
    /// [`axum::Extension<auth::Claims>`] once [`CoCoServer::into_router`]
    /// applies [`auth::jwt_middleware`].
    pub fn merge_protected(mut self, router: Router) -> Self {
        self.protected_routes = self.protected_routes.merge(router);
        self
    }

    /// Nests a [`Router`] under `path` within the server's JWT-protected routes.
    ///
    /// Intended for optional integration modules that expose authenticated HTTP
    /// endpoints (for example, nesting an FCM router at `"/fcm"`).
    pub fn nest_protected(mut self, path: &str, router: Router) -> Self {
        self.protected_routes = self.protected_routes.nest(path, router);
        self
    }

    /// Consumes the builder and produces the final Axum [`Router`].
    ///
    /// Applies [`auth::jwt_middleware`] to all protected routes and merges them
    /// with the public routes. Use this method when you need to attach outer
    /// Tower layers (such as CORS, request tracing, or TLS termination) before
    /// serving.
    pub fn into_router(self) -> Router {
        let protected = self.protected_routes.route_layer(middleware::from_fn_with_state(self.jwt, auth::jwt_middleware));
        self.public_routes.merge(protected)
    }

    /// Binds a TCP listener to `addr` and serves the assembled [`Router`] until
    /// shutdown.
    ///
    /// # Errors
    ///
    /// Returns an [`io::Error`] if binding `addr` or serving connections fails.
    pub async fn serve(self, addr: impl ToSocketAddrs) -> io::Result<()> {
        let listener = TcpListener::bind(addr).await?;
        info!("CoCo server listening on {}", listener.local_addr()?);
        axum::serve(listener, self.into_router()).await
    }
}
