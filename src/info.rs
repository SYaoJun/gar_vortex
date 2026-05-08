use crate::error::{GraphArError, Result};
use crate::types::*;
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

/// Graph information file
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GraphInfo {
    pub name: String,
    #[serde(default)]
    pub prefix: String,
    pub vertices: Vec<String>, // Vertex info file names
    pub edges: Vec<String>,    // Edge info file names
    #[serde(default = "version_default")]
    pub version: String,
    #[serde(flatten)]
    pub extra: HashMap<String, serde_yaml::Value>,
}

fn version_default() -> String {
    GRAPHAR_VERSION.to_string()
}

impl GraphInfo {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            prefix: String::new(),
            vertices: Vec::new(),
            edges: Vec::new(),
            version: GRAPHAR_VERSION.to_string(),
            extra: HashMap::new(),
        }
    }

    pub fn prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = prefix.into();
        self
    }

    pub fn add_vertex(mut self, vertex_info_file: impl Into<String>) -> Self {
        self.vertices.push(vertex_info_file.into());
        self
    }

    pub fn add_edge(mut self, edge_info_file: impl Into<String>) -> Self {
        self.edges.push(edge_info_file.into());
        self
    }

    /// Load graph info from YAML file
    pub fn load<P: AsRef<Path>>(path: P) -> Result<Self> {
        let content = std::fs::read_to_string(path)?;
        let info: GraphInfo = serde_yaml::from_str(&content)?;
        Ok(info)
    }

    /// Save graph info to YAML file
    pub fn save<P: AsRef<Path>>(&self, path: P) -> Result<()> {
        let content = serde_yaml::to_string(self)?;
        std::fs::write(path, content)?;
        Ok(())
    }

    /// Get the full path for a vertex info file
    pub fn vertex_info_path(&self, base_dir: impl AsRef<Path>, filename: impl AsRef<str>) -> PathBuf {
        let prefix = if self.prefix.is_empty() {
            base_dir.as_ref().to_path_buf()
        } else {
            base_dir.as_ref().join(&self.prefix)
        };
        prefix.join(filename.as_ref())
    }
}

/// Vertex information file
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VertexInfo {
    #[serde(rename = "type")]
    pub label: String,
    pub chunk_size: usize,
    pub prefix: String,
    pub property_groups: Vec<PropertyGroup>,
    #[serde(default = "version_default")]
    pub version: String,
    #[serde(flatten)]
    pub extra: HashMap<String, serde_yaml::Value>,
}

impl VertexInfo {
    pub fn new(label: impl Into<String>, chunk_size: usize) -> Self {
        Self {
            label: label.into(),
            chunk_size,
            prefix: String::new(),
            property_groups: Vec::new(),
            version: GRAPHAR_VERSION.to_string(),
            extra: HashMap::new(),
        }
    }

    pub fn prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = prefix.into();
        self
    }

    pub fn add_property_group(mut self, group: PropertyGroup) -> Self {
        self.property_groups.push(group);
        self
    }

    /// Load vertex info from YAML file
    pub fn load<P: AsRef<Path>>(path: P) -> Result<Self> {
        let content = std::fs::read_to_string(path)?;
        let info: VertexInfo = serde_yaml::from_str(&content)?;
        Ok(info)
    }

    /// Save vertex info to YAML file
    pub fn save<P: AsRef<Path>>(&self, path: P) -> Result<()> {
        let content = serde_yaml::to_string(self)?;
        std::fs::write(path, content)?;
        Ok(())
    }

    /// Get the file name for this vertex info
    pub fn info_filename(&self) -> String {
        format!("{}.vertex.yml", self.label)
    }

    /// Get the path for a specific vertex chunk
    pub fn chunk_path(
        &self,
        base_dir: impl AsRef<Path>,
        chunk_index: usize,
        group_index: usize,
    ) -> PathBuf {
        let group = &self.property_groups[group_index];
        let extension = match group.file_type {
            FileType::Vortex => "vortex",
            FileType::Parquet => "parquet",
            FileType::Csv => "csv",
            FileType::Json => "json",
            FileType::Orc => "orc",
        };
        base_dir
            .as_ref()
            .join(&self.prefix)
            .join(&group.prefix)
            .join(format!("chunk{}_{}.{}.{}", chunk_index, group_index, extension, "vtx"))
    }

    /// Get the chunk count for this vertex type
    pub fn chunk_count(&self, total_vertices: usize) -> usize {
        (total_vertices + self.chunk_size - 1) / self.chunk_size
    }

    /// Get the primary key property
    pub fn primary_key(&self) -> Option<&Property> {
        for group in &self.property_groups {
            for prop in &group.properties {
                if prop.is_primary {
                    return Some(prop);
                }
            }
        }
        None
    }

    /// Get all properties
    pub fn all_properties(&self) -> Vec<&Property> {
        self.property_groups
            .iter()
            .flat_map(|g| g.properties.iter())
            .collect()
    }

    /// Find property by name
    pub fn find_property(&self, name: &str) -> Option<(&Property, usize)> {
        for (group_idx, group) in self.property_groups.iter().enumerate() {
            for prop in &group.properties {
                if prop.name == name {
                    return Some((prop, group_idx));
                }
            }
        }
        None
    }
}

/// Edge information file
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EdgeInfo {
    #[serde(rename = "src_type")]
    pub src_label: String,
    #[serde(rename = "edge_type")]
    pub edge_label: String,
    #[serde(rename = "dst_type")]
    pub dst_label: String,
    pub chunk_size: usize,
    pub src_chunk_size: usize,
    pub dst_chunk_size: usize,
    #[serde(default)]
    pub directed: bool,
    pub prefix: String,
    pub adj_lists: Vec<AdjList>,
    #[serde(default)]
    pub property_groups: Vec<PropertyGroup>,
    #[serde(default = "version_default")]
    pub version: String,
    #[serde(flatten)]
    pub extra: HashMap<String, serde_yaml::Value>,
}

impl EdgeInfo {
    pub fn new(
        src_label: impl Into<String>,
        edge_label: impl Into<String>,
        dst_label: impl Into<String>,
        chunk_size: usize,
        src_chunk_size: usize,
        dst_chunk_size: usize,
    ) -> Self {
        Self {
            src_label: src_label.into(),
            edge_label: edge_label.into(),
            dst_label: dst_label.into(),
            chunk_size,
            src_chunk_size,
            dst_chunk_size,
            directed: false,
            prefix: String::new(),
            adj_lists: Vec::new(),
            property_groups: Vec::new(),
            version: GRAPHAR_VERSION.to_string(),
            extra: HashMap::new(),
        }
    }

    pub fn prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = prefix.into();
        self
    }

    pub fn directed(mut self, directed: bool) -> Self {
        self.directed = directed;
        self
    }

    pub fn add_adj_list(mut self, adj_list: AdjList) -> Self {
        self.adj_lists.push(adj_list);
        self
    }

    pub fn add_property_group(mut self, group: PropertyGroup) -> Self {
        self.property_groups.push(group);
        self
    }

    /// Load edge info from YAML file
    pub fn load<P: AsRef<Path>>(path: P) -> Result<Self> {
        let content = std::fs::read_to_string(path)?;
        let info: EdgeInfo = serde_yaml::from_str(&content)?;
        Ok(info)
    }

    /// Save edge info to YAML file
    pub fn save<P: AsRef<Path>>(&self, path: P) -> Result<()> {
        let content = serde_yaml::to_string(self)?;
        std::fs::write(path, content)?;
        Ok(())
    }

    /// Get the file name for this edge info
    pub fn info_filename(&self) -> String {
        format!(
            "{}_{}_{}.edge.yml",
            self.src_label, self.edge_label, self.dst_label
        )
    }

    /// Get the adjacency list for a specific type
    pub fn get_adj_list(&self, adj_list_type: AdjListType) -> Option<&AdjList> {
        self.adj_lists.iter().find(|a| a.adj_list_type() == adj_list_type)
    }

    /// Get the path for an adjacency list chunk
    pub fn adj_list_chunk_path(
        &self,
        base_dir: impl AsRef<Path>,
        adj_list: &AdjList,
        vertex_chunk_index: usize,
        edge_chunk_index: usize,
    ) -> PathBuf {
        let extension = match adj_list.file_type {
            FileType::Vortex => "vortex",
            FileType::Parquet => "parquet",
            FileType::Csv => "csv",
            FileType::Json => "json",
            FileType::Orc => "orc",
        };
        base_dir
            .as_ref()
            .join(&self.prefix)
            .join(&adj_list.prefix)
            .join(format!(
                "{}_{}.{}.{}",
                vertex_chunk_index, edge_chunk_index, extension, "adj"
            ))
    }

    /// Get the path for an offset table chunk
    pub fn offset_chunk_path(
        &self,
        base_dir: impl AsRef<Path>,
        adj_list: &AdjList,
        vertex_chunk_index: usize,
    ) -> PathBuf {
        let extension = match adj_list.file_type {
            FileType::Vortex => "vortex",
            FileType::Parquet => "parquet",
            FileType::Csv => "csv",
            FileType::Json => "json",
            FileType::Orc => "orc",
        };
        base_dir
            .as_ref()
            .join(&self.prefix)
            .join(&adj_list.prefix)
            .join(format!("{}_offset.{}.{}", vertex_chunk_index, extension, "off"))
    }

    /// Get the path for an edge property chunk
    pub fn edge_property_chunk_path(
        &self,
        base_dir: impl AsRef<Path>,
        adj_list: &AdjList,
        vertex_chunk_index: usize,
        edge_chunk_index: usize,
        group_index: usize,
    ) -> PathBuf {
        let group = &self.property_groups[group_index];
        let extension = match group.file_type {
            FileType::Vortex => "vortex",
            FileType::Parquet => "parquet",
            FileType::Csv => "csv",
            FileType::Json => "json",
            FileType::Orc => "orc",
        };
        base_dir
            .as_ref()
            .join(&self.prefix)
            .join(&adj_list.prefix)
            .join(format!(
                "{}_{}_{}.{}.{}",
                vertex_chunk_index, edge_chunk_index, group_index, extension, "epr"
            ))
    }

    /// Get all properties
    pub fn all_properties(&self) -> Vec<&Property> {
        self.property_groups
            .iter()
            .flat_map(|g| g.properties.iter())
            .collect()
    }

    /// Find property by name
    pub fn find_property(&self, name: &str) -> Option<(&Property, usize)> {
        for (group_idx, group) in self.property_groups.iter().enumerate() {
            for prop in &group.properties {
                if prop.name == name {
                    return Some((prop, group_idx));
                }
            }
        }
        None
    }
}

/// Graph builder for constructing a graph schema
pub struct GraphBuilder {
    name: String,
    prefix: String,
    vertices: IndexMap<String, VertexInfo>,
    edges: IndexMap<String, EdgeInfo>,
}

impl GraphBuilder {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            prefix: String::new(),
            vertices: IndexMap::new(),
            edges: IndexMap::new(),
        }
    }

    pub fn prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = prefix.into();
        self
    }

    pub fn add_vertex(mut self, vertex: VertexInfo) -> Self {
        let filename = vertex.info_filename();
        self.vertices.insert(filename, vertex);
        self
    }

    pub fn add_edge(mut self, edge: EdgeInfo) -> Self {
        let filename = edge.info_filename();
        self.edges.insert(filename, edge);
        self
    }

    pub fn build(self) -> (GraphInfo, Vec<VertexInfo>, Vec<EdgeInfo>) {
        let graph_info = GraphInfo {
            name: self.name,
            prefix: self.prefix,
            vertices: self.vertices.keys().cloned().collect(),
            edges: self.edges.keys().cloned().collect(),
            version: GRAPHAR_VERSION.to_string(),
            extra: HashMap::new(),
        };

        let vertices: Vec<VertexInfo> = self.vertices.into_values().collect();
        let edges: Vec<EdgeInfo> = self.edges.into_values().collect();

        (graph_info, vertices, edges)
    }
}
