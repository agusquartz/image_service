use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fmt;

/// A kind of work a processor can perform.
///
/// Capabilities describe dispatch eligibility. Their implementation-specific
/// settings belong in [`ProcessingRequest::options`], not in this shared API.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Capability {
    Image,
    Video,
    Document,
    Blob,
}

/// Resource bounds that apply across processing capabilities.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct ProcessingLimits {
    /// Maximum size of the artifact a processor may return.
    pub max_output_bytes: Option<u64>,
}

/// Input to a processor, independent of any particular file format.
#[derive(Clone, Debug)]
pub struct ProcessingRequest {
    pub source: Bytes,
    pub declared_media_type: Option<String>,
    pub limits: ProcessingLimits,
    /// Opaque, capability-specific options. Each processor validates and
    /// deserializes only the schema it owns.
    pub options: Value,
    /// Time spent waiting for capacity before this processor was invoked.
    pub queue_wait_us: u64,
}

/// Result returned by a processor. `metadata` is opaque to the Core and is
/// interpreted by the component that requested this capability.
#[derive(Clone, Debug)]
pub struct ProcessingOutput {
    pub bytes: Bytes,
    pub media_type: String,
    pub metadata: Value,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ProcessingError {
    UnsupportedMediaType(String),
    InvalidInput(String),
    Failed(String),
}

impl fmt::Display for ProcessingError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedMediaType(message)
            | Self::InvalidInput(message)
            | Self::Failed(message) => formatter.write_str(message),
        }
    }
}

impl std::error::Error for ProcessingError {}

pub trait Processor: Send + Sync {
    fn capability(&self) -> Capability;

    fn process(&self, request: ProcessingRequest) -> Result<ProcessingOutput, ProcessingError>;
}
