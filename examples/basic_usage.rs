//! Basic usage example for GraphAr Vortex implementation

use grapharv::{
    AdjList, AdjListType, DataType, EdgeInfo, EdgeReader, EdgeWriter,
    FilterBuilder, LabelFilter, Property,
    PropertyGroup, Result, VertexInfo, VertexReader, VertexWriter,
};
use grapharv::info::GraphBuilder;
use arrow_array::{ArrayRef, Int64Array, StringArray};
use std::collections::HashMap;
use std::sync::Arc;

fn main() -> Result<()> {
    let rt = tokio::runtime::Runtime::new()?;
    // Create a temporary directory for the example
    let temp_dir = tempfile::tempdir()?;
    let base_dir = temp_dir.path();

    println!("=== GraphAr Vortex Example ===");
    println!("Working directory: {:?}", base_dir);

    // 1. Define vertex schema (Person)
    let person_properties = vec![
        Property::new("id", DataType::Int64).primary_key(true),
        Property::new("firstName", DataType::String),
        Property::new("lastName", DataType::String),
        Property::new("gender", DataType::String),
    ];

    let person_group = PropertyGroup::new("properties")
        .add_property(person_properties[0].clone())
        .add_property(person_properties[1].clone())
        .add_property(person_properties[2].clone())
        .add_property(person_properties[3].clone());

    let person_vertex_info = VertexInfo::new("person", 100)
        .prefix("vertex/person")
        .add_property_group(person_group);

    // 2. Define edge schema (Person -knows-> Person)
    let knows_edge_info = EdgeInfo::new("person", "knows", "person", 1024, 100, 100)
        .prefix("edge/person_knows_person")
        .directed(false)
        .add_adj_list(AdjList::new(AdjListType::OrderedBySource, "ordered_by_source"))
        .add_adj_list(AdjList::new(AdjListType::OrderedByDest, "ordered_by_dest"));

    // 3. Build graph schema
    let (graph_info, vertices, edges) = GraphBuilder::new("social_network")
        .prefix("./")
        .add_vertex(person_vertex_info.clone())
        .add_edge(knows_edge_info.clone())
        .build();

    // 4. Save YAML info files
    let graph_yaml_path = base_dir.join("social_network.graph.yml");
    graph_info.save(&graph_yaml_path)?;
    println!("✓ Saved graph info to {:?}", graph_yaml_path);

    for vertex in &vertices {
        let vertex_yaml_path = base_dir.join(vertex.info_filename());
        vertex.save(&vertex_yaml_path)?;
        println!("✓ Saved vertex info to {:?}", vertex_yaml_path);
    }

    for edge in &edges {
        let edge_yaml_path = base_dir.join(edge.info_filename());
        edge.save(&edge_yaml_path)?;
        println!("✓ Saved edge info to {:?}", edge_yaml_path);
    }

    // 5. Write vertex data using Vortex format
    println!("\n=== Writing Vertex Data ===");
    {
        let mut vertex_writer = VertexWriter::new(person_vertex_info.clone(), base_dir);

        // Add some person vertices
        let persons = vec![
            (0i64, "Alice", "Smith", "female"),
            (1, "Bob", "Johnson", "male"),
            (2, "Charlie", "Brown", "male"),
            (3, "Diana", "Prince", "female"),
            (4, "Eve", "Davis", "female"),
        ];
        let person_count = persons.len();

        for (id, first, last, gender) in &persons {
            let mut properties: HashMap<String, ArrayRef> = HashMap::new();
            properties.insert(
                "id".to_string(),
                Arc::new(Int64Array::from(vec![*id])) as ArrayRef,
            );
            properties.insert(
                "firstName".to_string(),
                Arc::new(StringArray::from(vec![*first])) as ArrayRef,
            );
            properties.insert(
                "lastName".to_string(),
                Arc::new(StringArray::from(vec![*last])) as ArrayRef,
            );
            properties.insert(
                "gender".to_string(),
                Arc::new(StringArray::from(vec![*gender])) as ArrayRef,
            );
            vertex_writer.add_vertex(*id, properties)?;
        }

        vertex_writer.finish()?;
        println!("✓ Written {} person vertices", person_count);
    }

    // 6. Write edge data using Vortex format
    println!("\n=== Writing Edge Data ===");
    {
        let mut edge_writer = EdgeWriter::new(knows_edge_info.clone(), base_dir);

        // Add some edges (Alice knows Bob, Bob knows Charlie, etc.)
        let edges_data = vec![
            (0, 1), // Alice knows Bob
            (1, 2), // Bob knows Charlie
            (0, 2), // Alice knows Charlie
            (2, 3), // Charlie knows Diana
            (3, 4), // Diana knows Eve
            (0, 4), // Alice knows Eve
        ];

        // Write ordered edges by source
        edge_writer.add_ordered_edges(
            edges_data.clone(),
            AdjListType::OrderedBySource,
            0,
        )?;

        // Sort and write ordered edges by destination
        let mut edges_by_dest = edges_data.clone();
        edges_by_dest.sort_by_key(|(_, dst)| *dst);
        edge_writer.add_ordered_edges(
            edges_by_dest,
            AdjListType::OrderedByDest,
            0,
        )?;

        edge_writer.finish()?;
        println!("✓ Written {} edges", edges_data.len());
    }

    // 7. Read back vertex data
    println!("\n=== Reading Vertex Data ===");
    {
        let vertex_reader = VertexReader::new(person_vertex_info, base_dir);
        
        // Read first chunk
        let chunk = rt.block_on(vertex_reader.read_chunk(0, 0))?;
        println!("✓ Read vertex chunk with {} rows", chunk.num_rows());
        
        // Display the data
        for col in chunk.columns() {
            println!("  Column: {:?}", col.data_type());
        }

        // Read a specific vertex
        if let Some(vertex) = rt.block_on(vertex_reader.read_vertex(0, 0))? {
            println!("✓ Read vertex 0 with {} columns", vertex.num_columns());
        }
    }

    // 8. Read back edge data
    println!("\n=== Reading Edge Data ===");
    {
        let edge_reader = EdgeReader::new(knows_edge_info, base_dir);
        
        // Read adjacency list chunk
        let adj_chunk = rt.block_on(
            edge_reader.read_adj_list_chunk(AdjListType::OrderedBySource, 0, 0),
        )?;
        println!("✓ Read adjacency list chunk with {} edges", adj_chunk.num_rows());

        // Get edges for a specific vertex
        let edges = rt.block_on(
            edge_reader.get_edges_for_vertex(0, AdjListType::OrderedBySource),
        )?;
        println!("✓ Vertex 0 has {} outgoing edges", edges.len());
        for (src, dst) in &edges {
            println!("    Edge: {} -> {}", src, dst);
        }

        // Read offset table
        let offsets = rt.block_on(
            edge_reader.read_offset_chunk(AdjListType::OrderedBySource, 0),
        )?;
        if let Some(offsets) = offsets {
            println!("✓ Read offset table with {} entries", offsets.num_rows());
        }
    }

    // 9. Demonstrate filtering
    println!("\n=== Label Filtering ===");
    {
        let vertex_reader = VertexReader::new(
            VertexInfo::new("person", 100)
                .prefix("vertex/person")
                .add_property_group(
                    PropertyGroup::new("properties")
                        .add_property(Property::new("id", DataType::Int64).primary_key(true))
                        .add_property(Property::new("firstName", DataType::String))
                        .add_property(Property::new("lastName", DataType::String))
                        .add_property(Property::new("gender", DataType::String)),
                ),
            base_dir,
        );

        let chunk = rt.block_on(vertex_reader.read_chunk(0, 0))?;

        // Filter for female persons
        let female_filter = LabelFilter::new()
            .add_predicate(FilterBuilder::property_eq("gender", "female"));
        
        let filtered = female_filter.apply(&chunk)?;
        println!("✓ Filtered for female persons: {} results", filtered.num_rows());

        // Complex filter: female persons with id > 2
        let complex_filter = LabelFilter::new()
            .add_predicate(FilterBuilder::property_eq("gender", "female"))
            .add_predicate(FilterBuilder::property_gt("id", 2i64));
        
        let complex_filtered = complex_filter.apply(&chunk)?;
        println!("✓ Complex filter (female AND id > 2): {} results", complex_filtered.num_rows());

        // Filter for persons with names containing 'a'
        let contains_filter = LabelFilter::new()
            .add_predicate(FilterBuilder::property_contains("firstName", "a"));
        
        let contains_filtered = contains_filter.apply(&chunk)?;
        println!("✓ Filter for names containing 'a': {} results", contains_filtered.num_rows());
    }

    println!("\n=== Example Complete ===");
    Ok(())
}
