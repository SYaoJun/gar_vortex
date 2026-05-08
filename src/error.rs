use std::io;
use thiserror::Error;

pub type Result<T> = std::result::Result<T, GraphArError>;

#[derive(Error, Debug)]
pub enum GraphArError {
    #[error("IO error: {0}")]
    Io(#[from] io::Error),

    #[error("YAML serialization error: {0}")]
    Yaml(#[from] serde_yaml::Error),

    #[error("Vortex error: {0}")]
    Vortex(String),

    #[error("Arrow error: {0}")]
    Arrow(#[from] arrow::error::ArrowError),

    #[error("Invalid data type: {0}")]
    InvalidDataType(String),
    #[error("Invalid file type: {0}")]
    InvalidFileType(String),

    #[error("Invalid schema: {0}")]
    InvalidSchema(String),

    #[error("Chunk not found: {0}")]
    ChunkNotFound(String),

    #[error("Vertex/Edge not found: {0}")]
    NotFound(String),

    #[error("Invalid label: {0}")]
    InvalidLabel(String),

    #[error("Property not found: {0}")]
    PropertyNotFound(String),

    #[error("Invalid adjacency list type: {0}")]
    InvalidAdjListType(String),

    #[error("Filter error: {0}")]
    FilterError(String),

    #[error("Other error: {0}")]
    Other(String),
}

impl From<vortex_error::VortexError> for GraphArError {
    fn from(err: vortex_error::VortexError) -> Self {
        GraphArError::Vortex(err.to_string())
    }
}

impl From<Box<dyn std::error::Error>> for GraphArError {
    fn from(err: Box<dyn std::error::Error>) -> Self {
        GraphArError::Other(err.to_string())
    }
}
