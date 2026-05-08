//! Vertex reading and writing operations
use crate::error::{GraphArError, Result};
use crate::info::VertexInfo;
use crate::io::{create_schema, read_vortex_file, write_vortex_file};
use crate::types::{FileType, PropertyGroup, VertexId};
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use arrow_schema::Schema;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

/// Vertex data writer
pub struct VertexWriter {
    vertex_info: VertexInfo,
    base_dir: std::path::PathBuf,
    current_chunk: usize,
    chunk_buffers: HashMap<usize, Vec<RecordBatch>>, // group_index -> batches
    chunk_row_counts: HashMap<usize, usize>,         // group_index -> row count
}

impl VertexWriter {
    pub fn new(
        vertex_info: VertexInfo,
        base_dir: impl AsRef<Path>,
    ) -> Self {
        Self {
            vertex_info,
            base_dir: base_dir.as_ref().to_path_buf(),
            current_chunk: 0,
            chunk_buffers: HashMap::new(),
            chunk_row_counts: HashMap::new(),
        }
    }

    /// Add a vertex with its properties
    pub fn add_vertex(
        &mut self,
        internal_id: VertexId,
        properties: HashMap<String, ArrayRef>,
    ) -> Result<()> {
        let chunk_size = self.vertex_info.chunk_size;
        let chunk_index = (internal_id as usize) / chunk_size;

        // Update current chunk if needed
        if chunk_index > self.current_chunk {
            // Flush current chunk
            self.flush_chunk(self.current_chunk)?;
            self.current_chunk = chunk_index;
        }

        // Prepare data for each property group
        for group_idx in 0..self.vertex_info.property_groups.len() {
            let batch = {
                let group = &self.vertex_info.property_groups[group_idx];
                let schema = Arc::new(create_schema_for_group(group, true));

                // Build columns
                let mut columns: Vec<ArrayRef> = Vec::new();

                // Internal ID column
                columns.push(Arc::new(Int64Array::from(vec![internal_id])));

                // Property columns
                for prop in &group.properties {
                    if let Some(array) = properties.get(&prop.name) {
                        columns.push(array.clone());
                    } else if prop.is_nullable {
                        // Create null array
                        let null_array = arrow::array::new_null_array(&prop.data_type.to_arrow(), 1);
                        columns.push(null_array);
                    } else {
                        return Err(GraphArError::InvalidSchema(format!(
                            "Required property {} not provided",
                            prop.name
                        )));
                    }
                }

                RecordBatch::try_new(schema, columns).map_err(GraphArError::Arrow)?
            };

            self.chunk_buffers
                .entry(group_idx)
                .or_insert_with(Vec::new)
                .push(batch);

            *self.chunk_row_counts.entry(group_idx).or_insert(0) += 1;

            // Flush if chunk is full
            if self.chunk_row_counts[&group_idx] >= chunk_size {
                self.flush_chunk_group(chunk_index, group_idx)?;
            }
        }

        Ok(())
    }

    /// Flush a specific chunk
    fn flush_chunk(&mut self, chunk_index: usize) -> Result<()> {
        let group_indices: Vec<usize> = self.chunk_buffers.keys().cloned().collect();
        for group_idx in group_indices {
            self.flush_chunk_group(chunk_index, group_idx)?;
        }
        Ok(())
    }

    /// Flush a specific chunk group
    fn flush_chunk_group(&mut self, chunk_index: usize, group_idx: usize) -> Result<()> {
        if let Some(batches) = self.chunk_buffers.remove(&group_idx) {
            if batches.is_empty() {
                return Ok(());
            }

            let group = &self.vertex_info.property_groups[group_idx];
            
            // Only support Vortex format
            if group.file_type != FileType::Vortex {
                return Err(GraphArError::InvalidFileType(format!(
                    "File type {:?} not supported, only Vortex is supported",
                    group.file_type
                )));
            }

            // Concatenate batches
            let schema = batches[0].schema();
            let num_columns = batches[0].num_columns();
            
            let mut concatenated_columns: Vec<ArrayRef> = Vec::with_capacity(num_columns);
            for col_idx in 0..num_columns {
                let columns: Vec<&dyn arrow_array::Array> = batches
                    .iter()
                    .map(|b| b.column(col_idx).as_ref())
                    .collect();
                let concatenated = arrow::compute::concat(&columns)
                    .map_err(|e| GraphArError::Arrow(e))?;
                concatenated_columns.push(concatenated);
            }
            
            let batch = RecordBatch::try_new(schema, concatenated_columns)
                .map_err(|e| GraphArError::Arrow(e))?;

            // Ensure directory exists
            let chunk_path = self.vertex_info.chunk_path(
                &self.base_dir,
                chunk_index,
                group_idx,
            );
            if let Some(parent) = chunk_path.parent() {
                std::fs::create_dir_all(parent)?;
            }

            // Write to Vortex file
            let runtime = tokio::runtime::Runtime::new()?;
            runtime.block_on(async {
                write_vortex_file(&chunk_path, &batch).await
            })?;

            // Reset row count
            self.chunk_row_counts.remove(&group_idx);
        }

        Ok(())
    }

    /// Finish writing and flush any remaining data
    pub fn finish(mut self) -> Result<()> {
        // Flush all chunks
        for chunk_index in 0..=self.current_chunk {
            self.flush_chunk(chunk_index)?;
        }
        Ok(())
    }
}

/// Vertex data reader
pub struct VertexReader {
    vertex_info: VertexInfo,
    base_dir: std::path::PathBuf,
}

impl VertexReader {
    pub fn new(
        vertex_info: VertexInfo,
        base_dir: impl AsRef<Path>,
    ) -> Self {
        Self {
            vertex_info,
            base_dir: base_dir.as_ref().to_path_buf(),
        }
    }

    /// Read a specific chunk for a property group
    pub async fn read_chunk(
        &self,
        chunk_index: usize,
        group_index: usize,
    ) -> Result<RecordBatch> {
        let group = &self.vertex_info.property_groups[group_index];
        
        // Only support Vortex format
        if group.file_type != FileType::Vortex {
            return Err(GraphArError::InvalidFileType(format!(
                "File type {:?} not supported, only Vortex is supported",
                group.file_type
            )));
        }

        let chunk_path = self.vertex_info.chunk_path(
            &self.base_dir,
            chunk_index,
            group_index,
        );

        if !chunk_path.exists() {
            return Err(GraphArError::ChunkNotFound(format!(
                "Chunk file not found: {:?}",
                chunk_path
            )));
        }

        let schema = Arc::new(create_schema_for_group(group, true));
        read_vortex_file(&chunk_path, schema).await
    }

    /// Read all chunks for a property group
    pub async fn read_all_chunks(
        &self,
        group_index: usize,
    ) -> Result<Vec<RecordBatch>> {
        let group = &self.vertex_info.property_groups[group_index];
        let schema = Arc::new(create_schema_for_group(group, true));
        
        let mut batches = Vec::new();
        let mut chunk_index = 0;
        
        loop {
            let chunk_path = self.vertex_info.chunk_path(
                &self.base_dir,
                chunk_index,
                group_index,
            );
            
            if !chunk_path.exists() {
                break;
            }
            
            let batch = read_vortex_file(&chunk_path, schema.clone()).await?;
            batches.push(batch);
            chunk_index += 1;
        }
        
        Ok(batches)
    }

    /// Read a specific vertex by internal ID
    pub async fn read_vertex(
        &self,
        internal_id: VertexId,
        group_index: usize,
    ) -> Result<Option<RecordBatch>> {
        let chunk_size = self.vertex_info.chunk_size;
        let chunk_index = (internal_id as usize) / chunk_size;
        
        let batch = self.read_chunk(chunk_index, group_index).await?;
        
        // Find the row with the matching internal ID
        let id_array = batch
            .column_by_name("_internal_id")
            .ok_or_else(|| GraphArError::InvalidSchema(
                "_internal_id column not found".to_string()
            ))?;
        
        let id_array = id_array
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| GraphArError::InvalidDataType(
                "_internal_id column is not Int64".to_string()
            ))?;
        
        for row_idx in 0..id_array.len() {
            if id_array.value(row_idx) == internal_id {
                // Extract this row as a single-record batch
                let columns: Vec<ArrayRef> = batch
                    .columns()
                    .iter()
                    .map(|col| col.slice(row_idx, 1))
                    .collect();
                return Ok(Some(RecordBatch::try_new(batch.schema(), columns)?));
            }
        }
        
        Ok(None)
    }

    /// Get the number of chunks
    pub async fn chunk_count(&self, group_index: usize) -> Result<usize> {
        let mut count = 0;
        loop {
            let chunk_path = self.vertex_info.chunk_path(
                &self.base_dir,
                count,
                group_index,
            );
            if !chunk_path.exists() {
                break;
            }
            count += 1;
        }
        Ok(count)
    }

    /// Get all vertex info
    pub fn vertex_info(&self) -> &VertexInfo {
        &self.vertex_info
    }

    /// Find property group index by property name
    pub fn find_property_group(&self, property_name: &str) -> Option<usize> {
        for (idx, group) in self.vertex_info.property_groups.iter().enumerate() {
            for prop in &group.properties {
                if prop.name == property_name {
                    return Some(idx);
                }
            }
        }
        None
    }
}

/// Create Arrow schema for a property group
fn create_schema_for_group(group: &PropertyGroup, include_internal_id: bool) -> Schema {
    create_schema(&group.properties, include_internal_id)
}

impl FileType {
    fn extension(&self) -> &'static str {
        match self {
            FileType::Vortex => "vortex",
            FileType::Parquet => "parquet",
            FileType::Csv => "csv",
            FileType::Json => "json",
            FileType::Orc => "orc",
        }
    }
}

#[derive(Debug)]
struct InvalidFileType(String);

impl std::fmt::Display for InvalidFileType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for InvalidFileType {}
