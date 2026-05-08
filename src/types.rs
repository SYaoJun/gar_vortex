use serde::{Deserialize, Serialize};
use std::fmt;

/// GraphAr version
pub const GRAPHAR_VERSION: &str = "gar/v1";

/// File format for data storage
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileType {
    /// Vortex columnar format (replacing Parquet)
    Vortex,
    /// Legacy Parquet format (for compatibility)
    Parquet,
    /// CSV format
    Csv,
    /// JSON format
    Json,
    /// ORC format
    Orc,
}

impl Default for FileType {
    fn default() -> Self {
        FileType::Vortex
    }
}

impl fmt::Display for FileType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FileType::Vortex => write!(f, "vortex"),
            FileType::Parquet => write!(f, "parquet"),
            FileType::Csv => write!(f, "csv"),
            FileType::Json => write!(f, "json"),
            FileType::Orc => write!(f, "orc"),
        }
    }
}

/// Property data types supported by GraphAr
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DataType {
    Boolean,
    Int32,
    Int64,
    Float,
    Double,
    String,
    Date,
    Timestamp,
    Time,
    List(Box<DataType>),
}

impl DataType {
    /// Convert to Arrow data type
    pub fn to_arrow(&self) -> arrow::datatypes::DataType {
        use arrow::datatypes::DataType as ArrowType;
        match self {
            DataType::Boolean => ArrowType::Boolean,
            DataType::Int32 => ArrowType::Int32,
            DataType::Int64 => ArrowType::Int64,
            DataType::Float => ArrowType::Float32,
            DataType::Double => ArrowType::Float64,
            DataType::String => ArrowType::Utf8,
            DataType::Date => ArrowType::Date32,
            DataType::Timestamp => ArrowType::Timestamp(
                arrow::datatypes::TimeUnit::Millisecond,
                None,
            ),
            DataType::Time => ArrowType::Time32(arrow::datatypes::TimeUnit::Millisecond),
            DataType::List(inner) => ArrowType::List(
                std::sync::Arc::new(arrow::datatypes::Field::new(
                    "item",
                    inner.to_arrow(),
                    true,
                ))
            ),
        }
    }

    /// Convert to Vortex DType
    pub fn to_vortex(&self) -> vortex_dtype::DType {
        use vortex_dtype::{DType, Nullability, PType};
        let nullable = Nullability::Nullable;
        match self {
            DataType::Boolean => DType::Bool(nullable),
            DataType::Int32 => DType::Primitive(PType::I32, nullable),
            DataType::Int64 => DType::Primitive(PType::I64, nullable),
            DataType::Float => DType::Primitive(PType::F32, nullable),
            DataType::Double => DType::Primitive(PType::F64, nullable),
            DataType::String => DType::Utf8(nullable),
            DataType::Date => DType::Primitive(PType::I32, nullable),
            DataType::Timestamp => DType::Primitive(PType::I64, nullable),
            DataType::Time => DType::Primitive(PType::I32, nullable),
            DataType::List(inner) => {
                DType::List(
                    std::sync::Arc::new(inner.to_vortex()),
                    nullable,
                )
            }
        }
    }
}

/// Adjacency list type for edges
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AdjListType {
    /// Edges ordered by source vertex ID (CSR format)
    OrderedBySource,
    /// Edges ordered by destination vertex ID (CSC format)
    OrderedByDest,
    /// Unordered edges partitioned by source vertex ID (COO format)
    UnorderedBySource,
    /// Unordered edges partitioned by destination vertex ID (COO format)
    UnorderedByDest,
}

impl fmt::Display for AdjListType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AdjListType::OrderedBySource => write!(f, "ordered_by_source"),
            AdjListType::OrderedByDest => write!(f, "ordered_by_dest"),
            AdjListType::UnorderedBySource => write!(f, "unordered_by_source"),
            AdjListType::UnorderedByDest => write!(f, "unordered_by_dest"),
        }
    }
}

/// Property definition for vertices or edges
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Property {
    pub name: String,
    pub data_type: DataType,
    #[serde(default)]
    pub is_primary: bool,
    #[serde(default)]
    pub is_nullable: bool,
}

impl Property {
    pub fn new(name: impl Into<String>, data_type: DataType) -> Self {
        Self {
            name: name.into(),
            data_type,
            is_primary: false,
            is_nullable: true,
        }
    }

    pub fn primary_key(mut self, is_primary: bool) -> Self {
        self.is_primary = is_primary;
        if is_primary {
            self.is_nullable = false;
        }
        self
    }

    pub fn nullable(mut self, is_nullable: bool) -> Self {
        self.is_nullable = is_nullable;
        self
    }
}

/// Property group containing multiple properties stored together
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PropertyGroup {
    #[serde(default = "default_file_type")]
    pub file_type: FileType,
    pub prefix: String,
    pub properties: Vec<Property>,
}

fn default_file_type() -> FileType {
    FileType::Vortex
}

impl PropertyGroup {
    pub fn new(prefix: impl Into<String>) -> Self {
        Self {
            file_type: FileType::Vortex,
            prefix: prefix.into(),
            properties: Vec::new(),
        }
    }

    pub fn add_property(mut self, property: Property) -> Self {
        self.properties.push(property);
        self
    }

    pub fn file_type(mut self, file_type: FileType) -> Self {
        self.file_type = file_type;
        self
    }
}

/// Adjacency list definition for edges
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdjList {
    pub ordered: bool,
    pub aligned_by: String, // "src" or "dst"
    #[serde(default = "default_file_type")]
    pub file_type: FileType,
    pub prefix: String,
}

impl AdjList {
    pub fn new(adj_list_type: AdjListType, prefix: impl Into<String>) -> Self {
        let (ordered, aligned_by) = match adj_list_type {
            AdjListType::OrderedBySource => (true, "src".to_string()),
            AdjListType::OrderedByDest => (true, "dst".to_string()),
            AdjListType::UnorderedBySource => (false, "src".to_string()),
            AdjListType::UnorderedByDest => (false, "dst".to_string()),
        };
        Self {
            ordered,
            aligned_by,
            file_type: FileType::Vortex,
            prefix: prefix.into(),
        }
    }

    pub fn adj_list_type(&self) -> AdjListType {
        match (self.ordered, self.aligned_by.as_str()) {
            (true, "src") => AdjListType::OrderedBySource,
            (true, "dst") => AdjListType::OrderedByDest,
            (false, "src") => AdjListType::UnorderedBySource,
            (false, "dst") => AdjListType::UnorderedByDest,
            _ => AdjListType::UnorderedBySource,
        }
    }
}

/// Internal vertex ID type
pub type VertexId = i64;

/// Internal edge ID type
pub type EdgeId = i64;

/// Offset type for adjacency lists
pub type Offset = i64;
