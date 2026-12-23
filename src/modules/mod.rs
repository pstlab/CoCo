use crate::{CoCo, CoCoError, db::Database, kb::KnowledgeBase};

#[cfg(feature = "fcm")]
pub mod fcm;
#[cfg(feature = "mqtt")]
pub mod mqtt;
#[cfg(feature = "time")]
pub mod time;
#[cfg(feature = "ollama")]
pub mod ollama;

pub trait CoCoModule<D: Database>: Sized + Send + 'static {
    /// Called before persisted rules are loaded into CLIPS.
    /// Use this phase to register custom `deftemplate`s and UDFs.
    fn setup(&mut self, _kb: &KnowledgeBase) -> impl Future<Output = Result<(), CoCoError>> + Send {
        async { Ok(()) }
    }

    /// Called after the database has been hydrated into CLIPS.
    /// Use this phase to spawn background tasks, subscribe to events, or seed data.
    fn init(self, _coco: CoCo<D>) -> impl Future<Output = Result<(), CoCoError>> + Send {
        async { Ok(()) }
    }
}
