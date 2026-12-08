use coco::{CoCo, db::mongodb::MongoDB, server::CoCoServer};
use std::error::Error;
use tracing_subscriber::{EnvFilter, fmt};

#[cfg(feature = "auth")]
use coco::server::auth::{JwtConfig, mongodb::MongoAuth};

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    fmt().with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"))).init();

    let db = MongoDB::from_env().await?;
    let coco = CoCo::new(db).await?;
    let server = CoCoServer::new(coco);

    #[cfg(feature = "auth")]
    let server = {
        let auth = MongoAuth::from_env().await?;
        let jwt = jwt_from_env()?;
        server.with_auth(auth, jwt)
    };

    let host = std::env::var("COCO_HOST").unwrap_or_else(|_| "0.0.0.0".to_owned());
    let port: u16 = std::env::var("COCO_PORT").ok().and_then(|p| p.parse().ok()).unwrap_or(8080);

    server.serve((host.as_str(), port)).await?;
    Ok(())
}

#[cfg(feature = "auth")]
fn jwt_from_env() -> Result<JwtConfig, Box<dyn Error>> {
    let secret = match std::env::var("JWT_SECRET") {
        Ok(s) => s,
        Err(_) => {
            tracing::warn!("JWT_SECRET not set, falling back to insecure default secret");
            "default_secret".to_owned()
        }
    };

    let access_ttl: i64 = std::env::var("JWT_ACCESS_TTL_SECONDS").ok().and_then(|v| v.parse().ok()).unwrap_or(900); // 15 minutes

    let refresh_ttl: i64 = std::env::var("JWT_REFRESH_TTL_SECONDS").ok().and_then(|v| v.parse().ok()).unwrap_or(604_800); // 7 days

    Ok(JwtConfig::from_secret(secret.as_bytes(), access_ttl, refresh_ttl)?)
}
