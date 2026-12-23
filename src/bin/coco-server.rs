use axum::Router;
#[cfg(feature = "fcm")]
use coco::modules::fcm;
#[cfg(feature = "mqtt")]
use coco::modules::mqtt;
#[cfg(feature = "ollama")]
use coco::modules::ollama;
#[cfg(feature = "time")]
use coco::modules::time;
use coco::{
    CoCo,
    db::mongodb::MongoDB,
    server::{
        CoCoServer,
        auth::{JwtConfig, mongodb::MongoAuth},
    },
};
use std::{env, error::Error, path::Path};
use tower_http::services::ServeDir;
use tracing::{info, warn};
use tracing_subscriber::{EnvFilter, fmt};

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    fmt().with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"))).init();

    let db = MongoDB::from_env().await?;
    let builder = CoCo::builder(db.clone());

    #[cfg(feature = "time")]
    let builder = builder.with_module(time::TimeModule::default()).await?;

    #[cfg(feature = "mqtt")]
    let builder = if env::var("MQTT_BROKER").is_ok() {
        builder.with_module(mqtt::MqttModule::from_env()).await?
    } else {
        warn!("MQTT_BROKER not set, skipping MQTT module initialization");
        builder
    };

    #[cfg(feature = "fcm")]
    let (builder, fcm) = if env::var("FCM_PROJECT_ID").is_ok() {
        let module = fcm::FcmModule::from_env(db.clone())?;
        (builder.with_module(module.clone()).await?, Some(module))
    } else {
        warn!("FCM_PROJECT_ID not set, skipping FCM module initialization");
        (builder, None)
    };

    #[cfg(feature = "ollama")]
    let builder = if env::var("OLLAMA_URL").is_ok() || env::var("OLLAMA_HOST").is_ok() {
        builder.with_module(ollama::OllamaModule::from_env()).await?
    } else {
        warn!("OLLAMA_URL/OLLAMA_HOST not set, skipping Ollama module initialization");
        builder
    };

    let coco = builder.build().await?;
    let auth = MongoAuth::from_env().await?;
    let jwt = jwt_from_env()?;

    let server = CoCoServer::new(coco.clone(), auth, jwt);

    let server = match env::var("COCO_STATIC_DIR") {
        Ok(dir) if Path::new(&dir).is_dir() => {
            info!("Serving static web UI from '{dir}'");
            server.merge_public(Router::new().fallback_service(ServeDir::new(dir)))
        }
        Ok(dir) => {
            warn!("COCO_STATIC_DIR='{dir}' does not exist or is not a directory, skipping static web UI serving");
            server
        }
        Err(_) => {
            warn!("COCO_STATIC_DIR not set, skipping static web UI serving");
            server
        }
    };

    #[cfg(feature = "fcm")]
    let server = match fcm {
        Some(module) => server.nest_protected("/fcm", module.router(coco)),
        None => server,
    };

    let host = env::var("COCO_HOST").unwrap_or_else(|_| "0.0.0.0".to_owned());
    let port: u16 = env::var("COCO_PORT").ok().and_then(|p| p.parse().ok()).unwrap_or(8080);

    server.serve((host.as_str(), port)).await?;
    Ok(())
}

fn jwt_from_env() -> Result<JwtConfig, Box<dyn Error>> {
    let secret = match env::var("JWT_SECRET") {
        Ok(s) => s,
        Err(_) => {
            warn!("JWT_SECRET not set, falling back to insecure default secret");
            "default_secret".to_owned()
        }
    };

    let access_ttl: i64 = env::var("JWT_ACCESS_TTL_SECONDS").ok().and_then(|v| v.parse().ok()).unwrap_or(900);
    let refresh_ttl: i64 = env::var("JWT_REFRESH_TTL_SECONDS").ok().and_then(|v| v.parse().ok()).unwrap_or(604_800);

    Ok(JwtConfig::from_secret(secret.as_bytes(), access_ttl, refresh_ttl)?)
}
