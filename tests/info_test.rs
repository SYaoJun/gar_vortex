/// Tests for loading and validating YAML info files (graph, vertex, edge).
mod common;

use common::{load_edge_info, load_graph_info, load_vertex_info};
use grapharv::types::AdjListType;

#[test]
fn load_and_validate_graph_info() {
    let info = load_graph_info().expect("Failed to load graph YAML");
    assert_eq!(info.name, "test_graph");
    assert_eq!(info.prefix, "test_graph");
    assert_eq!(info.version, "gar/v1");
    assert_eq!(info.vertices.len(), 1);
    assert_eq!(info.edges.len(), 1);
    assert!(info.vertices.contains(&"person.vertex.yml".to_string()));
    assert!(info.edges.contains(&"person_knows_person.edge.yml".to_string()));
}

#[test]
fn load_and_validate_vertex_info() {
    let info = load_vertex_info().expect("Failed to load vertex YAML");
    assert_eq!(info.label, "person");
    assert_eq!(info.chunk_size, 4);
    assert_eq!(info.prefix, "person");
    assert_eq!(info.property_groups.len(), 2);

    // Group 0: id_and_name
    let g0 = &info.property_groups[0];
    assert_eq!(g0.prefix, "id_and_name");
    assert_eq!(g0.properties.len(), 2);
    assert_eq!(g0.properties[0].name, "id");
    assert!(g0.properties[0].is_primary);
    assert_eq!(g0.properties[1].name, "name");
    assert!(g0.properties[1].is_nullable);

    // Group 1: attributes
    let g1 = &info.property_groups[1];
    assert_eq!(g1.prefix, "attributes");
    assert_eq!(g1.properties.len(), 2);
    assert_eq!(g1.properties[0].name, "age");
    assert_eq!(g1.properties[1].name, "score");

    // Primary key
    let pk = info.primary_key().expect("No primary key found");
    assert_eq!(pk.name, "id");
}

#[test]
fn load_and_validate_edge_info() {
    let info = load_edge_info().expect("Failed to load edge YAML");
    assert_eq!(info.src_label, "person");
    assert_eq!(info.edge_label, "knows");
    assert_eq!(info.dst_label, "person");
    assert_eq!(info.chunk_size, 4);
    assert_eq!(info.src_chunk_size, 4);
    assert_eq!(info.dst_chunk_size, 4);
    assert!(info.directed);
    assert_eq!(info.prefix, "person_knows_person");
    assert_eq!(info.adj_lists.len(), 2);
    assert_eq!(info.property_groups.len(), 1);

    // Has ordered_by_source adj list
    let ordered = info
        .get_adj_list(AdjListType::OrderedBySource)
        .expect("OrderedBySource adj list not found");
    assert!(ordered.ordered);
    assert_eq!(ordered.prefix, "ordered_by_source");

    // Has unordered_by_source adj list
    let unordered = info
        .get_adj_list(AdjListType::UnorderedBySource)
        .expect("UnorderedBySource adj list not found");
    assert!(!unordered.ordered);
    assert_eq!(unordered.prefix, "unordered_by_source");

    // Edge properties
    let pg = &info.property_groups[0];
    assert_eq!(pg.prefix, "edge_props");
    assert_eq!(pg.properties[0].name, "weight");
    assert_eq!(pg.properties[1].name, "since");
}
