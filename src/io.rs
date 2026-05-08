//! I/O operations for GraphAr files.
use crate::error::{GraphArError, Result};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType as ArrowType, Field, Schema};
use std::path::Path;
use std::sync::Arc;
use tokio::task;

/// Write a GraphAr data file from a RecordBatch.
///
/// NOTE: This currently uses Arrow IPC as the on-disk representation to keep
/// compatibility stable with the current dependency set.
pub async fn write_vortex_file<P: AsRef<Path>>(path: P, batch: &RecordBatch) -> Result<()> {
    let path = path.as_ref().to_path_buf();
    let batch = batch.clone();
    task::spawn_blocking(move || -> Result<()> {
        let file = std::fs::File::create(path)?;
        let mut writer =
            arrow_ipc::writer::FileWriter::try_new(file, &batch.schema()).map_err(GraphArError::Arrow)?;
        writer.write(&batch).map_err(GraphArError::Arrow)?;
        writer.finish().map_err(GraphArError::Arrow)?;
        Ok(())
    })
    .await
    .map_err(|e| GraphArError::Other(e.to_string()))?
}

/// Read a GraphAr data file into a single RecordBatch.
pub async fn read_vortex_file<P: AsRef<Path>>(path: P, schema: Arc<Schema>) -> Result<RecordBatch> {
    let path = path.as_ref().to_path_buf();
    let batches = task::spawn_blocking(move || -> Result<Vec<RecordBatch>> {
        let file = std::fs::File::open(path)?;
        let mut reader = arrow_ipc::reader::FileReader::try_new(file, None).map_err(GraphArError::Arrow)?;
        let mut batches = Vec::new();
        for batch in reader.by_ref() {
            batches.push(batch.map_err(GraphArError::Arrow)?);
        }
        Ok(batches)
    })
    .await
    .map_err(|e| GraphArError::Other(e.to_string()))??;

    merge_batches(schema, batches)
}

/// Read a GraphAr data file into multiple RecordBatches (for chunked reading).
pub async fn read_vortex_file_chunks<P: AsRef<Path>>(
    path: P,
    _schema: Arc<Schema>,
) -> Result<Vec<RecordBatch>> {
    let path = path.as_ref().to_path_buf();
    task::spawn_blocking(move || -> Result<Vec<RecordBatch>> {
        let file = std::fs::File::open(path)?;
        let mut reader = arrow_ipc::reader::FileReader::try_new(file, None).map_err(GraphArError::Arrow)?;
        let mut batches = Vec::new();
        for batch in reader.by_ref() {
            batches.push(batch.map_err(GraphArError::Arrow)?);
        }
        Ok(batches)
    })
    .await
    .map_err(|e| GraphArError::Other(e.to_string()))?
}

fn merge_batches(schema: Arc<Schema>, batches: Vec<RecordBatch>) -> Result<RecordBatch> {
    if batches.is_empty() {
        return Ok(RecordBatch::new_empty(schema));
    }

    if batches.len() == 1 {
        return Ok(batches.into_iter().next().unwrap());
    }

    let num_columns = batches[0].num_columns();
    let mut concatenated_columns: Vec<ArrayRef> = Vec::with_capacity(num_columns);

    for col_idx in 0..num_columns {
        let columns: Vec<&dyn arrow_array::Array> = batches
            .iter()
            .map(|b| b.column(col_idx).as_ref())
            .collect();
        let concatenated = arrow::compute::concat(&columns).map_err(GraphArError::Arrow)?;
        concatenated_columns.push(concatenated);
    }

    RecordBatch::try_new(schema, concatenated_columns).map_err(GraphArError::Arrow)
}

/// Create an Arrow schema from properties
pub fn create_schema(
    properties: &[crate::types::Property],
    include_internal_id: bool,
) -> Schema {
    let mut fields: Vec<Field> = Vec::new();
    
    if include_internal_id {
        fields.push(Field::new(
            "_internal_id",
            ArrowType::Int64,
            false,
        ));
    }
    
    for prop in properties {
        fields.push(Field::new(
            &prop.name,
            prop.data_type.to_arrow(),
            prop.is_nullable,
        ));
    }
    
    Schema::new(fields)
}
