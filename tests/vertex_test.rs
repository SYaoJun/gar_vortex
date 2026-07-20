/// Tests for reading vertex data from pre-generated vortex files.
mod common;

use common::load_vertex_info;
use grapharv::VertexReader;
use std::path::Path;

fn fixtures_dir() -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("testing").join("test_graph")
}

#[test]
fn read_vertex_chunk_0_id_and_name() {
    let info = load_vertex_info().expect("Failed to load vertex YAML");
    let reader = VertexReader::new(info, fixtures_dir());
    let rt = tokio::runtime::Runtime::new().unwrap();

    // Read chunk 0, property group 0 (id_and_name)
    let batch = rt.block_on(reader.read_chunk(0, 0)).expect("Failed to read vertex chunk");
    assert_eq!(batch.num_rows(), 4, "Chunk 0 should have 4 rows");
    assert_eq!(batch.num_columns(), 3, "id_and_name should have 3 columns");

    // Column 0: _internal_id stored as part of row identity
    // Column 1: id (primary key)
    let id_col = batch.column(1);
    let id_array = id_col
        .as_any()
        .downcast_ref::<arrow_array::Int64Array>()
        .expect("id column should be Int64");
    assert_eq!(id_array.value(0), 100);
    assert_eq!(id_array.value(1), 101);
    assert_eq!(id_array.value(2), 102);
    assert_eq!(id_array.value(3), 103);

    // Column 2: name
    let name_col = batch.column(2);
    let name_array = name_col
        .as_any()
        .downcast_ref::<arrow_array::StringArray>()
        .expect("name column should be String");
    assert_eq!(name_array.value(0), "Alice");
    assert_eq!(name_array.value(1), "Bob");
    assert_eq!(name_array.value(2), "Charlie");
    assert_eq!(name_array.value(3), "Diana");
}

#[test]
fn read_vertex_chunk_0_attributes() {
    let info = load_vertex_info().expect("Failed to load vertex YAML");
    let reader = VertexReader::new(info, fixtures_dir());
    let rt = tokio::runtime::Runtime::new().unwrap();

    // Read chunk 0, property group 1 (attributes)
    let batch = rt.block_on(reader.read_chunk(0, 1)).expect("Failed to read vertex chunk");
    assert_eq!(batch.num_rows(), 4);
    assert_eq!(batch.num_columns(), 3);

    // Column 1: age
    let age_col = batch.column(1);
    let age_array = age_col
        .as_any()
        .downcast_ref::<arrow_array::Int32Array>()
        .expect("age should be Int32");
    assert_eq!(age_array.value(0), 30);
    assert_eq!(age_array.value(1), 25);
    assert_eq!(age_array.value(2), 35);
    assert_eq!(age_array.value(3), 28);

    // Column 2: score
    let score_col = batch.column(2);
    let score_array = score_col
        .as_any()
        .downcast_ref::<arrow_array::Float64Array>()
        .expect("score should be Float64");
    assert!((score_array.value(0) - 0.85).abs() < 1e-10);
    assert!((score_array.value(1) - 0.92).abs() < 1e-10);
    assert!((score_array.value(2) - 0.78).abs() < 1e-10);
    assert!((score_array.value(3) - 0.88).abs() < 1e-10);
}

#[test]
fn read_vertex_chunk_1_id_and_name() {
    let info = load_vertex_info().expect("Failed to load vertex YAML");
    let reader = VertexReader::new(info, fixtures_dir());
    let rt = tokio::runtime::Runtime::new().unwrap();

    // Read chunk 1, property group 0 (id_and_name) — last 2 vertices
    let batch = rt.block_on(reader.read_chunk(1, 0)).expect("Failed to read vertex chunk");
    assert_eq!(batch.num_rows(), 2);

    let id_col = batch.column(1);
    let id_array = id_col
        .as_any()
        .downcast_ref::<arrow_array::Int64Array>()
        .unwrap();
    assert_eq!(id_array.value(0), 104);
    assert_eq!(id_array.value(1), 105);

    let name_col = batch.column(2);
    let name_array = name_col
        .as_any()
        .downcast_ref::<arrow_array::StringArray>()
        .unwrap();
    assert_eq!(name_array.value(0), "Eve");
    assert_eq!(name_array.value(1), "Frank");
}

#[test]
fn read_vertex_chunk_1_attributes() {
    let info = load_vertex_info().expect("Failed to load vertex YAML");
    let reader = VertexReader::new(info, fixtures_dir());
    let rt = tokio::runtime::Runtime::new().unwrap();

    let batch = rt.block_on(reader.read_chunk(1, 1)).expect("Failed to read vertex chunk");
    assert_eq!(batch.num_rows(), 2);

    let age_col = batch.column(1);
    let age_array = age_col
        .as_any()
        .downcast_ref::<arrow_array::Int32Array>()
        .unwrap();
    assert_eq!(age_array.value(0), 22);
    assert_eq!(age_array.value(1), 40);

    let score_col = batch.column(2);
    let score_array = score_col
        .as_any()
        .downcast_ref::<arrow_array::Float64Array>()
        .unwrap();
    assert!((score_array.value(0) - 0.95).abs() < 1e-10);
    assert!((score_array.value(1) - 0.70).abs() < 1e-10);
}

#[test]
fn read_single_vertex() {
    let info = load_vertex_info().expect("Failed to load vertex YAML");
    let reader = VertexReader::new(info, fixtures_dir());
    let rt = tokio::runtime::Runtime::new().unwrap();

    // Read vertex 2 (Charlie)
    let result = rt
        .block_on(reader.read_vertex(2, 0))
        .expect("Failed to read vertex 2");
    assert!(result.is_some(), "Vertex 2 should exist");

    // Read vertex 6 (maps to existing chunk 1 but _internal_id 6 doesn't exist)
    let result = rt.block_on(reader.read_vertex(6, 0)).expect("Failed to query vertex 6");
    assert!(result.is_none(), "Vertex 6 should not exist");
}
