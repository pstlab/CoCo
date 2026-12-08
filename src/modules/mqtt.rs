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

pub struct MqttModule {
    broker: String,
    port: u16,
    client_id: String,
    topic_prefix: String,
    credentials: Option<(String, String)>,
}

impl MqttModule {
    pub fn new(broker: impl Into<String>, port: u16) -> Self {
        Self {
            broker: broker.into(),
            port,
            client_id: "coco-client".to_owned(),
            topic_prefix: "coco".to_owned(),
            credentials: None,
        }
    }

    pub fn with_client_id(mut self, client_id: impl Into<String>) -> Self {
        self.client_id = client_id.into();
        self
    }

    pub fn with_topic_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.topic_prefix = prefix.into().trim_matches('/').to_owned();
        self
    }

    pub fn with_credentials(mut self, username: impl Into<String>, password: impl Into<String>) -> Self {
        self.credentials = Some((username.into(), password.into()));
        self
    }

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
                            CoCoEvent::ClassCreated { .. } | CoCoEvent::RuleCreated { .. } | CoCoEvent::ObjectCreated { .. } | CoCoEvent::ClassAddedToObject { .. } => (events_topic.clone(), serde_json::to_string(&event)),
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

fn parse_timestamp(val: &Value) -> Option<Timestamp> {
    if let Some(s) = val.as_str() {
        s.parse().ok()
    } else if let Some(secs) = val.as_i64() {
        Timestamp::from_second(secs).ok()
    } else {
        None
    }
}
