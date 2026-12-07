use crate::{CoCo, db::Database};
use axum::Router;
use std::io;
use tokio::net::{TcpListener, ToSocketAddrs};
use tracing::info;
#[cfg(feature = "auth")]
use {
    auth::{AuthProvider, JwtConfig},
    axum::middleware,
};

#[cfg(feature = "auth")]
pub mod auth;
mod error;
pub mod routes;

pub struct CoCoServer {
    public_routes: Router,
    protected_routes: Router,
    #[cfg(feature = "auth")]
    auth: Option<(Router, JwtConfig)>,
}

impl CoCoServer {
    pub fn new<D: Database>(coco: CoCo<D>) -> Self {
        Self {
            public_routes: Router::new(),
            protected_routes: routes::coco_routes::<CoCo<D>, D>().with_state(coco),
            #[cfg(feature = "auth")]
            auth: None,
        }
    }

    #[cfg(feature = "auth")]
    pub fn with_auth<A: AuthProvider>(mut self, auth_provider: A, jwt: JwtConfig) -> Self {
        let auth_routes = auth::auth_routes(auth_provider, jwt.clone());
        self.auth = Some((auth_routes, jwt));
        self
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
        #[cfg(feature = "auth")]
        let (public, protected) = match self.auth {
            Some((auth_routes, jwt)) => (self.public_routes.nest("/auth", auth_routes), self.protected_routes.route_layer(middleware::from_fn_with_state(jwt, auth::jwt_middleware))),
            None => (self.public_routes, self.protected_routes),
        };

        #[cfg(not(feature = "auth"))]
        let (public, protected) = (self.public_routes, self.protected_routes);

        public.merge(protected)
    }

    pub async fn serve(self, addr: impl ToSocketAddrs) -> io::Result<()> {
        let listener = TcpListener::bind(addr).await?;
        info!("CoCo server listening on {}", listener.local_addr()?);
        axum::serve(listener, self.into_router()).await
    }
}
