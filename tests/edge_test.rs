/// Tests for reading edge data from pre-generated vortex files.
mod common;

use common::load_edge_info;
use grapharv::{EdgeReader, types::AdjListType};
use std::path::Path;

fn fixtures_dir() -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("testing").join("test_graph")
}

#[test]
fn read_ordered_adj_list_chunk_0() {
    let info = load_edge_info().expect("Failed to load edge YAML");
    let reader = EdgeReader::new(info, fixtures_dir());
    let rt = tokio::runtime::Runtime::new().unwrap();

    // Vertex chunk 0, edge chunk 0: first 4 edges (0->1, 0->2, 1->2, 1->3)
    let batch = rt
        .block_on(reader.read_adj_list_chunk(AdjListType::OrderedBySource, 0, 0))
        .expect("Failed to read adj list chunk");

    assert_eq!(batch.num_rows(), 4);
    assert_eq!(batch.num_columns(), 2);

    let src = batch
        .column(0)
        .as_any()
        .downcast_ref::<arrow_array::Int64Array>()
        .unwrap();
    let dst = batch
        .column(1)
        .as_any()
        .downcast_ref::<arrow_array::Int64Array>()
        .unwrap();

    assert_eq!(src.value(0), 0);
    assert_eq!(dst.value(0), 1);
    assert_eq!(src.value(1), 0);
    assert_eq!(dst.value(1), 2);
    assert_eq!(src.value(2), 1);
    assert_eq!(dst.value(2), 2);
    assert_eq!(src.value(3), 1);
    assert_eq!(dst.value(3), 3);
}

#[test]
fn read_ordered_adj_list_chunk_1() {
    let info = load_edge_info().expect("Failed to load edge YAML");
    let reader = EdgeReader::new(info, fixtures_dir());
    let rt = tokio::runtime::Runtime::new().unwrap();

    // Vertex chunk 0, edge chunk 1: remaining 2 edges (2->4, 3->0)
    let batch = rt
        .block_on(reader.read_adj_list_chunk(AdjListType::OrderedBySource, 0, 1))
        .expect("Failed to read adj list chunk");

    assert_eq!(batch.num_rows(), 2);
    let src = batch
        .column(0)
        .as_any()
        .downcast_ref::<arrow_array::Int64Array>()
        .unwrap();
    let dst = batch
        .column(1)
        .as_any()
        .downcast_ref::<arrow_array::Int64Array>()
        .unwrap();
    assert_eq!(src.value(0), 2);
    assert_eq!(dst.value(0), 4);
    assert_eq!(src.value(1), 3);
    assert_eq!(dst.value(1), 0);
}

#[test]
fn read_ordered_adj_list_chunk_2() {
    let info = load_edge_info().expect("Failed to load edge YAML");
    let reader = EdgeReader::new(info, fixtures_dir());
    let rt = tokio::runtime::Runtime::new().unwrap();

    // Vertex chunk 1, edge chunk 0: 3 edges (4->0, 4->5, 5->3)
    let batch = rt
        .block_on(reader.read_adj_list_chunk(AdjListType::OrderedBySource, 1, 0))
        .expect("Failed to read adj list chunk");

    assert_eq!(batch.num_rows(), 3);
    let src = batch
        .column(0)
        .as_any()
        .downcast_ref::<arrow_array::Int64Array>()
        .unwrap();
    let dst = batch
        .column(1)
        .as_any()
        .downcast_ref::<arrow_array::Int64Array>()
        .unwrap();
    assert_eq!(src.value(0), 4);
    assert_eq!(dst.value(0), 0);
    assert_eq!(src.value(1), 4);
    assert_eq!(dst.value(1), 5);
    assert_eq!(src.value(2), 5);
    assert_eq!(dst.value(2), 3);
}

#[test]
fn read_offset_table() {
    let info = load_edge_info().expect("Failed to load edge YAML");
    let reader = EdgeReader::new(info, fixtures_dir());
    let rt = tokio::runtime::Runtime::new().unwrap();

    // Vertex chunk 0 offset: [0, 2, 4, 5, 6]
    let offsets = rt
        .block_on(reader.read_offset_chunk(AdjListType::OrderedBySource, 0))
        .expect("Failed to read offset chunk");

    assert!(offsets.is_some(), "Offset table should exist");
    let offsets = offsets.unwrap();
    assert_eq!(offsets.num_rows(), 5); // 4 vertices + 1 extra

    let offset_col = offsets
        .column(0)
        .as_any()
        .downcast_ref::<arrow_array::Int64Array>()
        .unwrap();
    assert_eq!(offset_col.value(0), 0);
    assert_eq!(offset_col.value(1), 2);
    assert_eq!(offset_col.value(2), 4);
    assert_eq!(offset_col.value(3), 5);
    assert_eq!(offset_col.value(4), 6);

    // Vertex chunk 1 offset: [0, 2, 3]
    let offsets = rt
        .block_on(reader.read_offset_chunk(AdjListType::OrderedBySource, 1))
        .expect("Failed to read offset chunk");
    assert!(offsets.is_some());
    let offsets = offsets.unwrap();
    assert_eq!(offsets.num_rows(), 3); // 2 vertices + 1 extra

    let offset_col = offsets
        .column(0)
        .as_any()
        .downcast_ref::<arrow_array::Int64Array>()
        .unwrap();
    assert_eq!(offset_col.value(0), 0);
    assert_eq!(offset_col.value(1), 2);
    assert_eq!(offset_col.value(2), 3);
}

#[test]
fn get_edges_for_vertex() {
    let info = load_edge_info().expect("Failed to load edge YAML");
    let reader = EdgeReader::new(info, fixtures_dir());
    let rt = tokio::runtime::Runtime::new().unwrap();

    // Vertex 0 has 2 outgoing edges: (0->1), (0->2)
    let edges = rt
        .block_on(reader.get_edges_for_vertex(0, AdjListType::OrderedBySource))
        .expect("Failed to get edges for vertex 0");
    assert_eq!(edges.len(), 2);
    assert_eq!(edges[0], (0, 1));
    assert_eq!(edges[1], (0, 2));

    // Vertex 4 has 2 outgoing edges: (4->0), (4->5)
    let edges = rt
        .block_on(reader.get_edges_for_vertex(4, AdjListType::OrderedBySource))
        .expect("Failed to get edges for vertex 4");
    assert_eq!(edges.len(), 2);
    assert_eq!(edges[0], (4, 0));
    assert_eq!(edges[1], (4, 5));

    // Vertex 5 has 1 outgoing edge: (5->3)
    let edges = rt
        .block_on(reader.get_edges_for_vertex(5, AdjListType::OrderedBySource))
        .expect("Failed to get edges for vertex 5");
    assert_eq!(edges.len(), 1);
    assert_eq!(edges[0], (5, 3));

    // Vertex 999 has no edges
    let edges = rt
        .block_on(reader.get_edges_for_vertex(999, AdjListType::OrderedBySource))
        .expect("Failed to get edges for vertex 999");
    assert!(edges.is_empty());
}

#[test]
fn read_unordered_adj_list() {
    let info = load_edge_info().expect("Failed to load edge YAML");
    let reader = EdgeReader::new(info, fixtures_dir());
    let rt = tokio::runtime::Runtime::new().unwrap();

    // Unordered adjacency list should have same data (we used the same edges)
    let batch = rt
        .block_on(reader.read_adj_list_chunk(AdjListType::UnorderedBySource, 0, 0))
        .expect("Failed to read unordered adj list");

    assert!(batch.num_rows() > 0, "Should have edges in unordered adj list");

    // No offset table expected for unordered
    let offsets = rt
        .block_on(reader.read_offset_chunk(AdjListType::UnorderedBySource, 0))
        .expect("Failed to read offset for unordered");
    assert!(offsets.is_none(), "Unordered adj list should not have offset table");
}

#[test]
fn read_edge_properties() {
    let info = load_edge_info().expect("Failed to load edge YAML");
    let reader = EdgeReader::new(info, fixtures_dir());
    let rt = tokio::runtime::Runtime::new().unwrap();

    // Edge property chunk for vertex chunk 0, edge chunk 0
    let batch = rt
        .block_on(reader.read_property_chunk(
            AdjListType::OrderedBySource,
            0, // vertex chunk
            0, // edge chunk
            0, // property group
        ))
        .expect("Failed to read edge properties");

    assert_eq!(batch.num_rows(), 4);
    assert_eq!(batch.num_columns(), 2);

    let weight_col = batch
        .column(0)
        .as_any()
        .downcast_ref::<arrow_array::Float64Array>()
        .unwrap();
    let since_col = batch
        .column(1)
        .as_any()
        .downcast_ref::<arrow_array::Int64Array>()
        .unwrap();

    // First 4 edges: (0->1, weight=0.5), (0->2, weight=0.8), (1->2, weight=0.3), (1->3, weight=0.6)
    assert!((weight_col.value(0) - 0.5).abs() < 1e-10);
    assert_eq!(since_col.value(0), 2020);
    assert!((weight_col.value(1) - 0.8).abs() < 1e-10);
    assert_eq!(since_col.value(1), 2021);
    assert!((weight_col.value(2) - 0.3).abs() < 1e-10);
    assert_eq!(since_col.value(2), 2019);
    assert!((weight_col.value(3) - 0.6).abs() < 1e-10);
    assert_eq!(since_col.value(3), 2022);

    // Vertex chunk 1, edge chunk 0: last 3 edges
    let batch2 = rt
        .block_on(reader.read_property_chunk(
            AdjListType::OrderedBySource,
            1, // vertex chunk
            0, // edge chunk
            0, // property group
        ))
        .expect("Failed to read edge properties vchunk1");

    assert_eq!(batch2.num_rows(), 3);
    let w2 = batch2
        .column(0)
        .as_any()
        .downcast_ref::<arrow_array::Float64Array>()
        .unwrap();
    assert!((w2.value(0) - 0.7).abs() < 1e-10);
    assert!((w2.value(1) - 0.2).abs() < 1e-10);
    assert!((w2.value(2) - 0.1).abs() < 1e-10);
}
