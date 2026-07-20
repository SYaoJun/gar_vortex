/// Tests for label filtering on vertex data.
mod common;

use common::load_vertex_info;
use grapharv::{FilterBuilder, LabelFilter, VertexReader};
use std::path::Path;

fn fixtures_dir() -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("testing").join("test_graph")
}

#[test]
fn filter_equality() {
    let info = load_vertex_info().expect("Failed to load vertex YAML");
    let reader = VertexReader::new(info, fixtures_dir());
    let rt = tokio::runtime::Runtime::new().unwrap();

    let chunk = rt.block_on(reader.read_chunk(0, 0)).expect("Failed to read chunk");

    // Filter: name == "Alice"
    let filter = LabelFilter::new().add_predicate(FilterBuilder::property_eq("name", "Alice"));
    let result = filter.apply(&chunk).expect("Filter failed");
    assert_eq!(result.num_rows(), 1);

    let name_col = result
        .column(2)
        .as_any()
        .downcast_ref::<arrow_array::StringArray>()
        .unwrap();
    assert_eq!(name_col.value(0), "Alice");
}

#[test]
fn filter_contains() {
    let info = load_vertex_info().expect("Failed to load vertex YAML");
    let reader = VertexReader::new(info, fixtures_dir());
    let rt = tokio::runtime::Runtime::new().unwrap();

    let chunk = rt.block_on(reader.read_chunk(0, 0)).expect("Failed to read chunk");

    // Filter: name contains "a" (case-insensitive)
    let filter = LabelFilter::new().add_predicate(FilterBuilder::property_contains("name", "a"));
    let result = filter.apply(&chunk).expect("Filter failed");

    // Names in chunk 0: Alice, Bob, Charlie, Diana
    // Containing "a" (case-insensitive): Charlie, Diana = 2
    assert_eq!(result.num_rows(), 2, "'a' should match Charlie and Diana");

    // Filter: name contains "lie" (case-insensitive)
    let filter2 = LabelFilter::new().add_predicate(FilterBuilder::property_contains("name", "lie"));
    let result2 = filter2.apply(&chunk).expect("Filter failed");
    assert_eq!(result2.num_rows(), 1, "Only Charlie contains 'lie'");
}

#[test]
fn filter_numeric_range() {
    let info = load_vertex_info().expect("Failed to load vertex YAML");
    let reader = VertexReader::new(info, fixtures_dir());
    let rt = tokio::runtime::Runtime::new().unwrap();

    let chunk = rt.block_on(reader.read_chunk(0, 1)).expect("Failed to read chunk"); // attributes

    // Filter: age > 25
    let filter = LabelFilter::new().add_predicate(FilterBuilder::property_gt("age", 25i32));
    let result = filter.apply(&chunk).expect("Filter failed");
    assert_eq!(result.num_rows(), 3, "3 persons have age > 25");

    // Filter: age >= 30
    let filter2 = LabelFilter::new().add_predicate(FilterBuilder::property_gte("age", 30i32));
    let result2 = filter2.apply(&chunk).expect("Filter failed");
    assert_eq!(result2.num_rows(), 2, "2 persons have age >= 30");

    // Filter: score < 0.8
    let filter3 = LabelFilter::new().add_predicate(FilterBuilder::property_lt("score", 0.8f64));
    let result3 = filter3.apply(&chunk).expect("Filter failed");
    assert_eq!(result3.num_rows(), 1, "1 person has score < 0.8");

    // Filter: score == 0.88
    let filter4 = LabelFilter::new().add_predicate(FilterBuilder::property_eq("score", 0.88f64));
    let result4 = filter4.apply(&chunk).expect("Filter failed");
    assert_eq!(result4.num_rows(), 1, "1 person has score exactly 0.88");
}

#[test]
fn filter_combined() {
    let info = load_vertex_info().expect("Failed to load vertex YAML");
    let reader = VertexReader::new(info, fixtures_dir());
    let rt = tokio::runtime::Runtime::new().unwrap();

    let chunk = rt.block_on(reader.read_chunk(0, 1)).expect("Failed to read chunk"); // attributes

    // Combined filter: age > 25 AND score > 0.8
    let filter = LabelFilter::new()
        .add_predicate(FilterBuilder::property_gt("age", 25i32))
        .add_predicate(FilterBuilder::property_gt("score", 0.8f64));
    let result = filter.apply(&chunk).expect("Filter failed");

    // Persons with age > 25: Alice(30, 0.85), Charlie(35, 0.78), Diana(28, 0.88) = 3
    // Of those, score > 0.8: Alice(0.85), Diana(0.88) = 2
    assert_eq!(result.num_rows(), 2);
}

#[test]
fn filter_empty_result() {
    let info = load_vertex_info().expect("Failed to load vertex YAML");
    let reader = VertexReader::new(info, fixtures_dir());
    let rt = tokio::runtime::Runtime::new().unwrap();

    let chunk = rt.block_on(reader.read_chunk(0, 0)).expect("Failed to read chunk");

    // Filter that matches nothing
    let filter = LabelFilter::new().add_predicate(FilterBuilder::property_eq(
        "name",
        "NonExistentName",
    ));
    let result = filter.apply(&chunk).expect("Filter failed");
    assert_eq!(result.num_rows(), 0);
}
