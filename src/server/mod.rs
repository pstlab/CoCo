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

pub struct CoCoServer {
    public_routes: Router,
    protected_routes: Router,
    jwt: JwtConfig,
}

impl CoCoServer {
    pub fn new<D: Database, A: AuthProvider>(coco: CoCo<D>, auth_provider: A, jwt: JwtConfig) -> Self {
        let auth_routes = auth::auth_routes(auth_provider, jwt.clone());
        Self {
            public_routes: Router::new().nest("/auth", auth_routes),
            protected_routes: routes::coco_routes::<CoCo<D>, D>().with_state(coco),
            jwt,
        }
    }

    pub fn merge_public(mut self, router: Router) -> Self {
        self.public_routes = self.public_routes.merge(router);
        self
    }

    pub fn nest_public(mut self, path: &str, router: Router) -> Self {
        self.public_routes = self.public_routes.nest(path, router);
        self
    }

    pub fn merge_protected(mut self, router: Router) -> Self {
        self.protected_routes = self.protected_routes.merge(router);
        self
    }

    pub fn nest_protected(mut self, path: &str, router: Router) -> Self {
        self.protected_routes = self.protected_routes.nest(path, router);
        self
    }

    pub fn into_router(self) -> Router {
        let protected = self.protected_routes.route_layer(middleware::from_fn_with_state(self.jwt, auth::jwt_middleware));
        self.public_routes.merge(protected)
    }

    pub async fn serve(self, addr: impl ToSocketAddrs) -> io::Result<()> {
        let listener = TcpListener::bind(addr).await?;
        info!("CoCo server listening on {}", listener.local_addr()?);
        axum::serve(listener, self.into_router()).await
    }
}
