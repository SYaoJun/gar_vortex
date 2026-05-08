//! GraphAr Vortex Implementation
//!
//! A Rust implementation of the GraphAr graph storage format using Vortex
//! as the underlying columnar file format instead of Parquet.
//!
//! This implementation leverages Vortex's features:
//! - Zero-copy Arrow integration
//! - Extensible encodings (RLE, dictionary, etc.)
//! - Cascading compression
//! - Rich statistics for filter pushdown
//! - High-performance compute kernels

pub mod error;
pub mod types;
pub mod info;
pub mod vertex;
pub mod edge;
pub mod filter;
pub mod io;

pub use error::{GraphArError, Result};
pub use types::*;
pub use info::{GraphInfo, VertexInfo, EdgeInfo};
pub use vertex::{VertexReader, VertexWriter};
pub use edge::{EdgeReader, EdgeWriter};
pub use filter::{LabelFilter, FilterBuilder};
