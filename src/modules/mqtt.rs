//! Bidirectional MQTT v5 integration module for [`CoCo`].
//!
//! Enabled via the `mqtt` Cargo feature, this module bridges a [`CoCo`] instance
//! with an MQTT v5 broker so that external IoT devices and services can both
//! observe knowledge-base events and push property updates.
//!
//! # Topic Layout
//!
//! All topics are rooted at the configured prefix (default: `"coco"`):
//!
//! | Topic | Direction | Payload |
//! | :--- | :--- | :--- |
//! | `{prefix}/events` | Outbound | JSON-serialized [`CoCoEvent`] for schema/lifecycle events (`class-created`, `rule-created`, `domain-created`, `object-created`, `class-added-to-object`, `planner-updated`). |
//! | `{prefix}/{object_id}/static` | Bidirectional | JSON object mapping static property names to values. |
//! | `{prefix}/{object_id}/dynamic` | Bidirectional | JSON object `{"values": { ... }, "timestamp": ...}`. On inbound messages, `timestamp` is optional and accepts either an RFC 3339 string or Unix epoch seconds. |
//!
//! Inbound subscriptions use MQTT v5 `no_local = true` to prevent echo loops
//! from messages published by CoCo itself, and are automatically re-established
//! on every broker reconnection (`ConnAck`).
//!
//! # Example
//!
//! ```no_run
//! use coco::{CoCo, CoCoError, db::Database, modules::mqtt::MqttModule};
//!
//! async fn attach_mqtt<D: Database>(db: D) -> Result<CoCo<D>, CoCoError> {
//!     let mqtt = MqttModule::new("localhost", 1883)
//!         .with_client_id("coco-lab")
//!         .with_topic_prefix("lab/coco")
//!         .with_credentials("user", "password");
//!
//!     CoCo::builder(db).with_module(mqtt).await?.build().await
//! }
//! ```

use crate::{CoCo, CoCoError, CoCoEvent, db::Database, modules::CoCoModule};
use jiff::Timestamp;
use rumqttc::v5::{
    AsyncClient, Event, MqttOptions,
    mqttbytes::{
        QoS,
        v5::{Filter, Packet},
    },
};
use serde_json::{Value, json};
use std::{env, time::Duration};
use tokio::sync::broadcast::error::RecvError;
use tracing::{error, info, trace, warn};

/// Configuration and runtime bridge for connecting [`CoCo`] to an MQTT v5 broker.
///
/// Construct an instance with [`MqttModule::new`] or [`MqttModule::from_env`],
/// customize it with the builder methods, and register it via
/// [`crate::CoCoBuilder::with_module`].
pub struct MqttModule {
    broker: String,
    port: u16,
    client_id: String,
    topic_prefix: String,
    credentials: Option<(String, String)>,
}

impl MqttModule {
    /// Creates a new MQTT module targeting `broker:port`.
    ///
    /// Uses `"coco-client"` as the default client ID, `"coco"` as the topic
    /// prefix, and connects without authentication credentials.
    pub fn new(broker: impl Into<String>, port: u16) -> Self {
        Self {
            broker: broker.into(),
            port,
            client_id: "coco-client".to_owned(),
            topic_prefix: "coco".to_owned(),
            credentials: None,
        }
    }

    /// Sets the MQTT client identifier sent during connection.
    ///
    /// Configure distinct client IDs when multiple CoCo instances share the
    /// same broker to avoid session takeovers.
    pub fn with_client_id(mut self, client_id: impl Into<String>) -> Self {
        self.client_id = client_id.into();
        self
    }

    /// Sets the root topic prefix used for all published and subscribed topics.
    ///
    /// Leading and trailing `/` characters are stripped automatically
    /// (for example, `"/lab/coco/"` becomes `"lab/coco"`).
    pub fn with_topic_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.topic_prefix = prefix.into().trim_matches('/').to_owned();
        self
    }

    /// Sets the username and password used to authenticate with the MQTT broker.
    pub fn with_credentials(mut self, username: impl Into<String>, password: impl Into<String>) -> Self {
        self.credentials = Some((username.into(), password.into()));
        self
    }

    /// Builds an [`MqttModule`] from environment variables.
    ///
    /// | Variable | Default | Description |
    /// | :--- | :--- | :--- |
    /// | `MQTT_BROKER` | `"localhost"` | Broker hostname or IP address. |
    /// | `MQTT_PORT` | `1883` | Broker TCP port. |
    /// | `MQTT_CLIENT_ID` | `"coco-client"` | MQTT client identifier. |
    /// | `MQTT_TOPIC_PREFIX` | `"coco"` | Root topic prefix. |
    /// | `MQTT_USERNAME` / `MQTT_PASSWORD` | *(unset)* | Broker credentials (both must be set to enable authentication). |
    pub fn from_env() -> Self {
        let broker = env::var("MQTT_BROKER").unwrap_or_else(|_| "localhost".to_owned());
        let port = env::var("MQTT_PORT").ok().and_then(|p| p.parse().ok()).unwrap_or(1883);
        let mut module = Self::new(broker, port);

        if let Ok(client_id) = env::var("MQTT_CLIENT_ID") {
            module = module.with_client_id(client_id);
        }
        if let Ok(prefix) = env::var("MQTT_TOPIC_PREFIX") {
            module = module.with_topic_prefix(prefix);
        }
        if let (Ok(user), Ok(pass)) = (env::var("MQTT_USERNAME"), env::var("MQTT_PASSWORD")) {
            module = module.with_credentials(user, pass);
        }

        module
    }
}

impl<D: Database> CoCoModule<D> for MqttModule {
    /// Starts the MQTT v5 client and spawns two background Tokio tasks:
    ///
    /// 1. **Outbound publisher**: subscribes to [`CoCo::subscribe`] and forwards
    ///    knowledge-base events to `{prefix}/events`, `{prefix}/{object_id}/static`,
    ///    and `{prefix}/{object_id}/dynamic` with QoS 1 (`AtLeastOnce`).
    /// 2. **Inbound event loop**: polls the broker connection (retrying every
    ///    2 seconds on error), subscribes to `{prefix}/+/static` and
    ///    `{prefix}/+/dynamic` with `no_local = true` upon every `ConnAck`, and
    ///    applies incoming JSON updates via [`CoCo::set_values_from_json`].
    async fn init(self, coco: CoCo<D>) -> Result<(), CoCoError> {
        info!("Starting MQTT client '{}' connecting to {}:{}", self.client_id, self.broker, self.port);

        let mut options = MqttOptions::new(&self.client_id, &self.broker, self.port);
        options.set_keep_alive(Duration::from_secs(15));
        if let Some((user, pass)) = &self.credentials {
            options.set_credentials(user, pass);
        }

        let (client, mut eventloop) = AsyncClient::new(options, 64);

        // Task 1: CoCoEvent -> MQTT
        let pub_client = client.clone();
        let pub_prefix = self.topic_prefix.clone();
        let mut rx = coco.subscribe();
        tokio::spawn(async move {
            let events_topic = format!("{pub_prefix}/events");

            loop {
                match rx.recv().await {
                    Ok(event) => {
                        let (topic, payload) = match &event {
                            CoCoEvent::ClassCreated { .. } | CoCoEvent::RuleCreated { .. } | CoCoEvent::DomainCreated { .. } | CoCoEvent::ObjectCreated { .. } | CoCoEvent::ClassAddedToObject { .. } | CoCoEvent::PlannerUpdated { .. } => (events_topic.clone(), serde_json::to_string(&event)),
                            CoCoEvent::PropertiesUpdated { object_id, properties } => (format!("{pub_prefix}/{object_id}/static"), serde_json::to_string(properties)),
                            CoCoEvent::ValuesUpdated { object_id, values, timestamp } => {
                                let msg = json!({ "values": values, "timestamp": timestamp });
                                (format!("{pub_prefix}/{object_id}/dynamic"), serde_json::to_string(&msg))
                            }
                        };

                        match payload {
                            Ok(body) => {
                                if let Err(e) = pub_client.publish(&topic, QoS::AtLeastOnce, false, body).await {
                                    error!("Failed to publish MQTT message on '{topic}': {e}");
                                }
                            }
                            Err(e) => error!("Failed to serialize MQTT payload for '{topic}': {e}"),
                        }
                    }
                    Err(RecvError::Lagged(skipped)) => {
                        warn!("MQTT publisher lagged behind by {skipped} events");
                    }
                    Err(RecvError::Closed) => {
                        info!("CoCo event channel closed, stopping MQTT publisher");
                        break;
                    }
                }
            }
        });

        // Task 2: MQTT -> CoCo
        let broker = self.broker;
        let port = self.port;
        let prefix = self.topic_prefix;
        let topic_head = format!("{prefix}/");

        tokio::spawn(async move {
            loop {
                let notification = match eventloop.poll().await {
                    Ok(n) => n,
                    Err(e) => {
                        error!("MQTT connection error ({broker}:{port}): {e}");
                        tokio::time::sleep(Duration::from_secs(2)).await;
                        continue;
                    }
                };

                match notification {
                    Event::Incoming(Packet::ConnAck(_)) => {
                        info!("Connected to MQTT broker at {broker}:{port}");
                        let sub_client = client.clone();
                        let filters = [format!("{prefix}/+/static"), format!("{prefix}/+/dynamic")].into_iter().map(|path| {
                            let mut f = Filter::new(path, QoS::AtLeastOnce);
                            f.nolocal = true;
                            f
                        });
                        tokio::spawn(async move {
                            if let Err(e) = sub_client.subscribe_many(filters).await {
                                error!("Failed to subscribe to MQTT topics: {e}");
                            }
                        });
                    }
                    Event::Incoming(Packet::Publish(publish)) => {
                        let topic = String::from_utf8_lossy(&publish.topic);
                        trace!("Received MQTT message on topic '{topic}'");

                        let Some((object_id, msg_type)) = topic.strip_prefix(&topic_head).and_then(|rest| rest.split_once('/')) else {
                            warn!("Ignoring MQTT message with unexpected topic format: '{topic}'");
                            continue;
                        };

                        let payload = match serde_json::from_slice::<Value>(&publish.payload) {
                            Ok(v) => v,
                            Err(e) => {
                                warn!("Failed to parse MQTT JSON payload on '{topic}': {e}");
                                continue;
                            }
                        };

                        let (values, timestamp) = match msg_type {
                            "static" => (payload, None),
                            "dynamic" => {
                                let Some(values) = payload.get("values").cloned() else {
                                    warn!("MQTT message on '{topic}' is missing 'values' field");
                                    continue;
                                };
                                let ts = payload.get("timestamp").and_then(parse_timestamp);
                                (values, ts)
                            }
                            _ => {
                                warn!("Ignoring MQTT message with unknown suffix '{msg_type}' on '{topic}'");
                                continue;
                            }
                        };

                        if let Err(e) = coco.set_values_from_json(object_id.to_owned(), values, timestamp).await {
                            error!("Failed to apply MQTT update for object '{object_id}': {e}");
                        }
                    }
                    _ => {}
                }
            }
        });

        Ok(())
    }
}

/// Parses a JSON timestamp encoded either as an RFC 3339 string or as Unix epoch seconds.
fn parse_timestamp(val: &Value) -> Option<Timestamp> {
    if let Some(s) = val.as_str() {
        s.parse().ok()
    } else if let Some(secs) = val.as_i64() {
        Timestamp::from_second(secs).ok()
    } else {
        None
    }
}
