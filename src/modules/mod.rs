use crate::{CoCo, CoCoError, db::Database};

#[cfg(feature = "fcm")]
pub mod fcm;
#[cfg(feature = "mqtt")]
pub mod mqtt;

pub trait CoCoModule<D: Database>: Send + 'static {
    fn init(self, coco: CoCo<D>) -> impl Future<Output = Result<(), CoCoError>> + Send;
}
