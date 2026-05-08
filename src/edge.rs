//! Edge reading and writing operations
use crate::error::{GraphArError, Result};
use crate::info::EdgeInfo;
use crate::io::{read_vortex_file, write_vortex_file};
use crate::types::{AdjList, AdjListType, FileType, Offset, PropertyGroup, VertexId};
use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch};
use arrow_schema::{DataType as ArrowDataType, Field, Schema};
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

/// Edge data writer
pub struct EdgeWriter {
    edge_info: EdgeInfo,
    base_dir: std::path::PathBuf,
    current_vertex_chunk: usize,
    current_edge_chunk: usize,
    edge_buffers: HashMap<String, Vec<EdgeRecord>>, // adj_list_prefix -> edges
    offset_buffers: HashMap<String, Vec<Offset>>,  // adj_list_prefix -> offsets
}

#[derive(Clone)]
struct EdgeRecord {
    src_id: VertexId,
    dst_id: VertexId,
    properties: HashMap<String, ArrayRef>,
}

impl EdgeWriter {
    pub fn new(
        edge_info: EdgeInfo,
        base_dir: impl AsRef<Path>,
    ) -> Self {
        Self {
            edge_info,
            base_dir: base_dir.as_ref().to_path_buf(),
            current_vertex_chunk: 0,
            current_edge_chunk: 0,
            edge_buffers: HashMap::new(),
            offset_buffers: HashMap::new(),
        }
    }

    /// Add an edge
    pub fn add_edge(
        &mut self,
        src_id: VertexId,
        dst_id: VertexId,
        adj_list_type: AdjListType,
        properties: HashMap<String, ArrayRef>,
    ) -> Result<()> {
        let (adj_prefix, aligned_by) = {
            let adj_list = self
                .edge_info
                .get_adj_list(adj_list_type)
                .ok_or_else(|| {
                    GraphArError::InvalidAdjListType(format!(
                        "Adjacency list type {:?} not defined for this edge",
                        adj_list_type
                    ))
                })?;
            (adj_list.prefix.clone(), adj_list.aligned_by.clone())
        };
        
        // Determine vertex chunk based on alignment
        let vertex_chunk_index = if aligned_by == "src" {
            (src_id as usize) / self.edge_info.src_chunk_size
        } else {
            (dst_id as usize) / self.edge_info.dst_chunk_size
        };

        // Update current vertex chunk if needed
        if vertex_chunk_index > self.current_vertex_chunk {
            self.flush_vertex_chunk(self.current_vertex_chunk)?;
            self.current_vertex_chunk = vertex_chunk_index;
        }

        let edge_record = EdgeRecord {
            src_id,
            dst_id,
            properties,
        };

        // Add to buffer
        let buffer_key = format!("{}_{}", adj_prefix, vertex_chunk_index);
        self.edge_buffers
            .entry(buffer_key)
            .or_insert_with(Vec::new)
            .push(edge_record);

        Ok(())
    }

    /// Add edges in batch (for ordered edges)
    pub fn add_ordered_edges(
        &mut self,
        edges: Vec<(VertexId, VertexId)>,
        adj_list_type: AdjListType,
        vertex_chunk_index: usize,
    ) -> Result<()> {
        let adj_list = self
            .edge_info
            .get_adj_list(adj_list_type)
            .ok_or_else(|| {
                GraphArError::InvalidAdjListType(format!(
                    "Adjacency list type {:?} not defined",
                    adj_list_type
                ))
            })?;

        let edge_chunk_size = self.edge_info.chunk_size;
        
        // Build offset table
        let src_chunk_size = if adj_list.aligned_by == "src" {
            self.edge_info.src_chunk_size
        } else {
            self.edge_info.dst_chunk_size
        };
        
        let mut offsets = vec![0 as Offset];
        let mut current_offset = 0;
        let mut current_vertex_id = (vertex_chunk_index * src_chunk_size) as VertexId;
        
        for (src_id, dst_id) in &edges {
            while current_vertex_id < *if adj_list.aligned_by == "src" { src_id } else { dst_id } {
                offsets.push(current_offset);
                current_vertex_id += 1;
            }
            current_offset += 1;
        }
        
        // Add final offsets for remaining vertices in chunk
        let vertices_in_chunk = (vertex_chunk_index + 1) * src_chunk_size;
        while offsets.len() <= vertices_in_chunk - (vertex_chunk_index * src_chunk_size) {
            offsets.push(current_offset);
        }
        
        // Store offset buffer
        let offset_key = format!("{}_{}_offset", adj_list.prefix, vertex_chunk_index);
        self.offset_buffers.insert(offset_key, offsets);

        // Split edges into chunks and write
        let chunks: Vec<Vec<(VertexId, VertexId)>> = edges
            .chunks(edge_chunk_size)
            .map(|c| c.to_vec())
            .collect();

        for (chunk_idx, chunk_edges) in chunks.iter().enumerate() {
            self.write_edge_chunk(
                adj_list,
                vertex_chunk_index,
                chunk_idx,
                chunk_edges.clone(),
            )?;
        }

        Ok(())
    }

    fn write_edge_chunk(
        &self,
        adj_list: &AdjList,
        vertex_chunk_index: usize,
        edge_chunk_index: usize,
        edges: Vec<(VertexId, VertexId)>,
    ) -> Result<()> {
        // Write adjacency list
        let src_ids: Vec<VertexId> = edges.iter().map(|(s, _)| *s).collect();
        let dst_ids: Vec<VertexId> = edges.iter().map(|(_, d)| *d).collect();

        let schema = Arc::new(Schema::new(vec![
            Field::new("src_id", ArrowDataType::Int64, false),
            Field::new("dst_id", ArrowDataType::Int64, false),
        ]));

        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(src_ids)),
                Arc::new(Int64Array::from(dst_ids)),
            ],
        ).map_err(|e| GraphArError::Arrow(e))?;

        let adj_chunk_path = self.edge_info.adj_list_chunk_path(
            &self.base_dir,
            adj_list,
            vertex_chunk_index,
            edge_chunk_index,
        );
        
        if let Some(parent) = adj_chunk_path.parent() {
            std::fs::create_dir_all(parent)?;
        }

        let runtime = tokio::runtime::Runtime::new()?;
        runtime.block_on(async {
            write_vortex_file(&adj_chunk_path, &batch).await
        })?;

        Ok(())
    }

    fn flush_vertex_chunk(&mut self, vertex_chunk_index: usize) -> Result<()> {
        // Flush edge buffers for this vertex chunk
        for (key, edges) in &self.edge_buffers {
            if key.ends_with(&format!("_{}", vertex_chunk_index)) {
                // Extract adj_list prefix
                let adj_prefix = key.rsplit_once('_').map(|(p, _)| p).unwrap_or(key);
                
                // Find adj_list info
                let adj_list = self
                    .edge_info
                    .adj_lists
                    .iter()
                    .find(|a| a.prefix == adj_prefix)
                    .ok_or_else(|| {
                        GraphArError::InvalidAdjListType(format!(
                            "Adjacency list with prefix {} not found",
                            adj_prefix
                        ))
                    })?;

                let edge_chunk_size = self.edge_info.chunk_size;
                
                // Group edges into chunks
                let chunks: Vec<Vec<&EdgeRecord>> = edges
                    .chunks(edge_chunk_size)
                    .map(|chunk| chunk.iter().collect())
                    .collect();

                for (chunk_idx, chunk_edges) in chunks.iter().enumerate() {
                    let src_ids: Vec<VertexId> = chunk_edges.iter().map(|e| e.src_id).collect();
                    let dst_ids: Vec<VertexId> = chunk_edges.iter().map(|e| e.dst_id).collect();

                    // Write adjacency list
                    let schema = Arc::new(Schema::new(vec![
                        Field::new("src_id", ArrowDataType::Int64, false),
                        Field::new("dst_id", ArrowDataType::Int64, false),
                    ]));

                    let batch = RecordBatch::try_new(
                        schema,
                        vec![
                            Arc::new(Int64Array::from(src_ids)),
                            Arc::new(Int64Array::from(dst_ids)),
                        ],
                    ).map_err(|e| GraphArError::Arrow(e))?;

                    let adj_chunk_path = self.edge_info.adj_list_chunk_path(
                        &self.base_dir,
                        adj_list,
                        vertex_chunk_index,
                        chunk_idx,
                    );

                    let runtime = tokio::runtime::Runtime::new()?;
                    runtime.block_on(async {
                        write_vortex_file(&adj_chunk_path, &batch).await
                    })?;

                    // Write properties if any
                    for (group_idx, group) in self.edge_info.property_groups.iter().enumerate() {
                        if group.file_type != FileType::Vortex {
                            continue;
                        }

                        let prop_schema = Arc::new(create_edge_property_schema(group));
                        let mut columns: Vec<ArrayRef> = Vec::new();

                        for prop in &group.properties {
                            if let Some(first_edge) = chunk_edges.first() {
                                if let Some(array) = first_edge.properties.get(&prop.name) {
                                    // TODO: collect all values
                                    columns.push(array.clone());
                                } else {
                                    let null_array = arrow::array::new_null_array(
                                        &prop.data_type.to_arrow(),
                                        chunk_edges.len(),
                                    );
                                    columns.push(null_array);
                                }
                            }
                        }

                        if !columns.is_empty() {
                            let prop_batch = RecordBatch::try_new(prop_schema, columns)
                                .map_err(|e| GraphArError::Arrow(e))?;

                            let prop_chunk_path = self.edge_info.edge_property_chunk_path(
                                &self.base_dir,
                                adj_list,
                                vertex_chunk_index,
                                chunk_idx,
                                group_idx,
                            );

                            runtime.block_on(async {
                                write_vortex_file(&prop_chunk_path, &prop_batch).await
                            })?;
                        }
                    }
                }
            }
        }

        // Write offset table for ordered edges
        for (key, offsets) in &self.offset_buffers {
            if key.ends_with(&format!("_{}_offset", vertex_chunk_index)) {
                let adj_prefix = key
                    .trim_end_matches(&format!("_{}_offset", vertex_chunk_index))
                    .to_string();

                let adj_list = self
                    .edge_info
                    .adj_lists
                    .iter()
                    .find(|a| a.prefix == adj_prefix)
                    .ok_or_else(|| {
                        GraphArError::InvalidAdjListType(format!(
                            "Adjacency list with prefix {} not found",
                            adj_prefix
                        ))
                    })?;

                // Only write offsets for ordered adjacency lists
                if adj_list.ordered {
                    let offset_schema = Arc::new(Schema::new(vec![
                        Field::new("offset", ArrowDataType::Int64, false),
                    ]));

                    let batch = RecordBatch::try_new(
                        offset_schema,
                        vec![Arc::new(Int64Array::from(offsets.clone()))],
                    ).map_err(|e| GraphArError::Arrow(e))?;

                    let offset_path = self.edge_info.offset_chunk_path(
                        &self.base_dir,
                        adj_list,
                        vertex_chunk_index,
                    );

                    let runtime = tokio::runtime::Runtime::new()?;
                    runtime.block_on(async {
                        write_vortex_file(&offset_path, &batch).await
                    })?;
                }
            }
        }

        // Clear buffers for this vertex chunk
        self.edge_buffers
            .retain(|k, _| !k.ends_with(&format!("_{}", vertex_chunk_index)));
        self.offset_buffers
            .retain(|k, _| !k.ends_with(&format!("_{}_offset", vertex_chunk_index)));

        Ok(())
    }

    /// Finish writing and flush any remaining data
    pub fn finish(mut self) -> Result<()> {
        for vertex_chunk in 0..=self.current_vertex_chunk {
            self.flush_vertex_chunk(vertex_chunk)?;
        }
        Ok(())
    }
}

/// Edge data reader
pub struct EdgeReader {
    edge_info: EdgeInfo,
    base_dir: std::path::PathBuf,
}

impl EdgeReader {
    pub fn new(
        edge_info: EdgeInfo,
        base_dir: impl AsRef<Path>,
    ) -> Self {
        Self {
            edge_info,
            base_dir: base_dir.as_ref().to_path_buf(),
        }
    }

    /// Read adjacency list chunk
    pub async fn read_adj_list_chunk(
        &self,
        adj_list_type: AdjListType,
        vertex_chunk_index: usize,
        edge_chunk_index: usize,
    ) -> Result<RecordBatch> {
        let adj_list = self
            .edge_info
            .get_adj_list(adj_list_type)
            .ok_or_else(|| {
                GraphArError::InvalidAdjListType(format!(
                    "Adjacency list type {:?} not defined",
                    adj_list_type
                ))
            })?;

        if adj_list.file_type != FileType::Vortex {
            return Err(GraphArError::InvalidFileType(
                format!("File type {:?} not supported", adj_list.file_type)
            ));
        }

        let chunk_path = self.edge_info.adj_list_chunk_path(
            &self.base_dir,
            adj_list,
            vertex_chunk_index,
            edge_chunk_index,
        );

        let schema = Arc::new(Schema::new(vec![
            Field::new("src_id", ArrowDataType::Int64, false),
            Field::new("dst_id", ArrowDataType::Int64, false),
        ]));

        read_vortex_file(&chunk_path, schema).await
    }

    /// Read offset table chunk
    pub async fn read_offset_chunk(
        &self,
        adj_list_type: AdjListType,
        vertex_chunk_index: usize,
    ) -> Result<Option<RecordBatch>> {
        let adj_list = self
            .edge_info
            .get_adj_list(adj_list_type)
            .ok_or_else(|| {
                GraphArError::InvalidAdjListType(format!(
                    "Adjacency list type {:?} not defined",
                    adj_list_type
                ))
            })?;

        if !adj_list.ordered {
            return Ok(None); // No offset table for unordered edges
        }

        if adj_list.file_type != FileType::Vortex {
            return Err(GraphArError::InvalidFileType(
                format!("File type {:?} not supported", adj_list.file_type)
            ));
        }

        let offset_path = self.edge_info.offset_chunk_path(
            &self.base_dir,
            adj_list,
            vertex_chunk_index,
        );

        if !offset_path.exists() {
            return Ok(None);
        }

        let schema = Arc::new(Schema::new(vec![
            Field::new("offset", ArrowDataType::Int64, false),
        ]));

        let batch = read_vortex_file(&offset_path, schema).await?;
        Ok(Some(batch))
    }

    /// Get all edges for a vertex using offset table
    pub async fn get_edges_for_vertex(
        &self,
        vertex_id: VertexId,
        adj_list_type: AdjListType,
    ) -> Result<Vec<(VertexId, VertexId)>> {
        let adj_list = self
            .edge_info
            .get_adj_list(adj_list_type)
            .ok_or_else(|| {
                GraphArError::InvalidAdjListType(format!(
                    "Adjacency list type {:?} not defined",
                    adj_list_type
                ))
            })?;

        let chunk_size = if adj_list.aligned_by == "src" {
            self.edge_info.src_chunk_size
        } else {
            self.edge_info.dst_chunk_size
        };

        let vertex_chunk_index = (vertex_id as usize) / chunk_size;
        let vertex_offset_in_chunk = (vertex_id as usize) % chunk_size;

        // Read offset table
        let offset_batch = self
            .read_offset_chunk(adj_list_type, vertex_chunk_index)
            .await?;

        if let Some(batch) = offset_batch {
            let offset_array = batch
                .column_by_name("offset")
                .ok_or_else(|| GraphArError::InvalidSchema(
                    "offset column not found".to_string()
                ))?
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| GraphArError::InvalidDataType(
                    "offset column is not Int64".to_string()
                ))?;

            let start_offset = offset_array.value(vertex_offset_in_chunk) as usize;
            let end_offset = if vertex_offset_in_chunk + 1 < offset_array.len() {
                offset_array.value(vertex_offset_in_chunk + 1) as usize
            } else {
                // Calculate from remaining chunks
                start_offset // Simplified - should sum all remaining chunks
            };

            // Read edges from relevant chunks
            let edge_chunk_size = self.edge_info.chunk_size;
            let start_chunk = start_offset / edge_chunk_size;
            let end_chunk = end_offset / edge_chunk_size;

            let mut edges = Vec::new();
            for chunk_idx in start_chunk..=end_chunk {
                let chunk_batch = self
                    .read_adj_list_chunk(adj_list_type, vertex_chunk_index, chunk_idx)
                    .await?;

                let src_array = chunk_batch
                    .column_by_name("src_id")
                    .ok_or_else(|| GraphArError::InvalidSchema(
                        "src_id column not found".to_string()
                    ))?
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or_else(|| GraphArError::InvalidDataType(
                        "src_id column is not Int64".to_string()
                    ))?;

                let dst_array = chunk_batch
                    .column_by_name("dst_id")
                    .ok_or_else(|| GraphArError::InvalidSchema(
                        "dst_id column not found".to_string()
                    ))?
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or_else(|| GraphArError::InvalidDataType(
                        "dst_id column is not Int64".to_string()
                    ))?;

                for row in 0..src_array.len() {
                    edges.push((src_array.value(row), dst_array.value(row)));
                }
            }

            // Filter to edges within the offset range
            let edges_in_range: Vec<(VertexId, VertexId)> = edges
                .into_iter()
                .skip(start_offset % edge_chunk_size)
                .take(end_offset - start_offset)
                .collect();

            Ok(edges_in_range)
        } else {
            // No offset table - read all chunks and filter
            let mut all_edges = Vec::new();
            let mut chunk_idx = 0;

            loop {
                match self.read_adj_list_chunk(adj_list_type, vertex_chunk_index, chunk_idx).await {
                    Ok(chunk_batch) => {
                        let src_array = chunk_batch
                            .column_by_name("src_id")
                            .ok_or_else(|| GraphArError::InvalidSchema(
                                "src_id column not found".to_string()
                            ))?
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .ok_or_else(|| GraphArError::InvalidDataType(
                                "src_id column is not Int64".to_string()
                            ))?;

                        let dst_array = chunk_batch
                            .column_by_name("dst_id")
                            .ok_or_else(|| GraphArError::InvalidSchema(
                                "dst_id column not found".to_string()
                            ))?
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .ok_or_else(|| GraphArError::InvalidDataType(
                                "dst_id column is not Int64".to_string()
                            ))?;

                        for row in 0..src_array.len() {
                            let src = src_array.value(row);
                            let dst = dst_array.value(row);
                            
                            let match_id = if adj_list.aligned_by == "src" { src } else { dst };
                            if match_id == vertex_id {
                                all_edges.push((src, dst));
                            }
                        }
                    }
                    Err(_) => break,
                }
                chunk_idx += 1;
            }

            Ok(all_edges)
        }
    }

    /// Read edge property chunk
    pub async fn read_property_chunk(
        &self,
        adj_list_type: AdjListType,
        vertex_chunk_index: usize,
        edge_chunk_index: usize,
        group_index: usize,
    ) -> Result<RecordBatch> {
        let adj_list = self
            .edge_info
            .get_adj_list(adj_list_type)
            .ok_or_else(|| {
                GraphArError::InvalidAdjListType(format!(
                    "Adjacency list type {:?} not defined",
                    adj_list_type
                ))
            })?;

        let group = &self.edge_info.property_groups[group_index];
        
        if group.file_type != FileType::Vortex {
            return Err(GraphArError::InvalidFileType(
                format!("File type {:?} not supported", group.file_type)
            ));
        }

        let chunk_path = self.edge_info.edge_property_chunk_path(
            &self.base_dir,
            adj_list,
            vertex_chunk_index,
            edge_chunk_index,
            group_index,
        );

        let schema = Arc::new(create_edge_property_schema(group));
        read_vortex_file(&chunk_path, schema).await
    }

    /// Get edge info
    pub fn edge_info(&self) -> &EdgeInfo {
        &self.edge_info
    }
}

/// Create Arrow schema for edge properties
fn create_edge_property_schema(group: &PropertyGroup) -> Schema {
    let fields: Vec<Field> = group
        .properties
        .iter()
        .map(|p| Field::new(&p.name, p.data_type.to_arrow(), p.is_nullable))
        .collect();
    Schema::new(fields)
}
