# GraphAr Vortex Implementation

A Rust implementation of the [GraphAr](https://graphar.apache.org/) graph storage format using [Vortex](https://vortex.dev/) as the underlying columnar file format instead of Parquet.

## Features

### Core Features
- **Vortex Columnar Format**: Replaces Parquet with Vortex for superior compression and query performance
- **Property Graph Model**: Full support for property vertices and edges
- **Chunked Storage**: Efficient chunked storage for vertices and edges
- **Adjacency Lists**: Multiple adjacency list types (CSR, CSC, COO)
- **YAML Metadata**: GraphAr-compatible YAML info files

### Vortex-Specific Advantages
- **Zero-Copy Arrow Integration**: Seamless conversion to/from Apache Arrow arrays
- **Extensible Encodings**: Built-in RLE, dictionary, and custom encodings
- **Cascading Compression**: Nested encoding schemes for maximum compression
- **Rich Statistics**: Lazy-loaded summary statistics for filter pushdown
- **High-Performance Compute**: Optimized compute kernels for encoded data

### Filter Capabilities
- Property-based filtering (equals, not equals, greater than, less than)
- String operations (contains, starts with)
- List operations (IN clause)
- Complex boolean logic (AND, OR, NOT)
- Label filtering for vertices and edges

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                    GraphAr Vortex                           │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  ┌──────────────────┐    ┌──────────────────────────────┐   │
│  │  Graph/Vertex/   │    │      Filter Engine           │   │
│  │  Edge Info       │    │  - Property filters          │   │
│  │  (YAML)          │    │  - Label filters             │   │
│  └──────────────────┘    │  - Boolean logic             │   │
│                          └──────────────────────────────┘   │
│  ┌──────────────────┐    ┌──────────────────────────────┐   │
│  │  Vertex Writer   │    │      I/O Layer               │   │
│  │  Vertex Reader   │───▶│  - Vortex file format        │   │
│  └──────────────────┘    │  - Arrow integration         │   │
│                          │  - Async read/write          │   │
│  ┌──────────────────┐    └──────────────────────────────┘   │
│  │  Edge Writer     │                                       │
│  │  Edge Reader     │                                       │
│  └──────────────────┘                                       │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

## Quick Start

### Creating a Graph

```rust
use grapharv::*;

// Define vertex properties
let person_group = PropertyGroup::new("properties")
    .add_property(Property::new("id", DataType::Int64).primary_key(true))
    .add_property(Property::new("name", DataType::String))
    .add_property(Property::new("age", DataType::Int32));

let person_vertex = VertexInfo::new("person", 100)
    .prefix("vertex/person")
    .add_property_group(person_group);

// Define edge
let knows_edge = EdgeInfo::new("person", "knows", "person", 1024, 100, 100)
    .add_adj_list(AdjList::new(AdjListType::OrderedBySource, "ordered_by_src"));

// Build graph schema
let (graph_info, vertices, edges) = GraphBuilder::new("social_network")
    .add_vertex(person_vertex.clone())
    .add_edge(knows_edge)
    .build();
```

### Writing Data

```rust
// Write vertices
let mut vertex_writer = VertexWriter::new(person_vertex, "/path/to/data");

let mut properties = HashMap::new();
properties.insert("id".to_string(), 
    Arc::new(Int64Array::from(vec![0])) as ArrayRef);
properties.insert("name".to_string(), 
    Arc::new(StringArray::from(vec!["Alice"])) as ArrayRef);
properties.insert("age".to_string(), 
    Arc::new(Int32Array::from(vec![30])) as ArrayRef);

vertex_writer.add_vertex(0, properties)?;
vertex_writer.finish()?;

// Write edges
let mut edge_writer = EdgeWriter::new(knows_edge, "/path/to/data");
edge_writer.add_ordered_edges(
    vec![(0, 1), (0, 2), (1, 2)],  // (src, dst) pairs
    AdjListType::OrderedBySource,
    0,  // vertex chunk index
)?;
edge_writer.finish()?;
```

### Reading Data with Filters

```rust
let vertex_reader = VertexReader::new(person_vertex, "/path/to/data");
let chunk = vertex_reader.read_chunk(0, 0).await?;

// Filter for persons aged 30+
let filter = LabelFilter::new()
    .add_predicate(FilterBuilder::property_gte("age", 30i32));

let filtered = filter.apply(&chunk)?;
```

### Edge Queries

```rust
let edge_reader = EdgeReader::new(knows_edge, "/path/to/data");

// Get all edges from vertex 0
let edges = edge_reader
    .get_edges_for_vertex(0, AdjListType::OrderedBySource)
    .await?;

for (src, dst) in edges {
    println!("Edge: {} -> {}", src, dst);
}
```

## File Format

### YAML Info Files

**Graph Info** (`{name}.graph.yml`):
```yaml
name: social_network
prefix: ./
vertices:
  - person.vertex.yml
edges:
  - person_knows_person.edge.yml
version: gar/v1
```

**Vertex Info** (`{label}.vertex.yml`):
```yaml
type: person
chunk_size: 100
prefix: vertex/person
property_groups:
  - properties:
      - name: id
        data_type: int64
        is_primary: true
      - name: name
        data_type: string
version: gar/v1
```

**Edge Info** (`{src}_{edge}_{dst}.edge.yml`):
```yaml
src_type: person
edge_type: knows
dst_type: person
chunk_size: 1024
src_chunk_size: 100
dst_chunk_size: 100
directed: false
prefix: edge/person_knows_person
adj_lists:
  - ordered: true
    aligned_by: src
    file_type: vortex
    prefix: ordered_by_src
version: gar/v1
```

### Data Files (Vortex Format)

- Vertex chunks: `{prefix}/properties/chunk{X}_{Y}.vortex.vtx`
- Edge adjacency lists: `{prefix}/ordered_by_src/{vertex_chunk}_{edge_chunk}.vortex.adj`
- Edge offset tables: `{prefix}/ordered_by_src/{vertex_chunk}_offset.vortex.off`
- Edge properties: `{prefix}/ordered_by_src/{vertex_chunk}_{edge_chunk}_{group}.vortex.epr`

## Supported Data Types

| GraphAr Type | Arrow Type | Vortex Type |
|-------------|-----------|-------------|
| Boolean | Boolean | Bool |
| Int32 | Int32 | I32 |
| Int64 | Int64 | I64 |
| Float | Float32 | F32 |
| Double | Float64 | F64 |
| String | Utf8 | Utf8 |
| Date | Date32 | I32 |
| Timestamp | Timestamp(ms) | I64 |
| List<T> | List<T> | List<T> |

## Dependencies

```toml
[dependencies]
grapharv = { path = "path/to/grapharv" }
tokio = { version = "1", features = ["full"] }
arrow = "54"
```

## Building

```bash
cd /Users/yaojun/db/grapharv
cargo build --release
```

## Running Example

```bash
cd /Users/yaojun/db/grapharv
cargo run --example basic_usage
```

## Testing

```bash
cd /Users/yaojun/db/grapharv
cargo test
```

## License

MIT OR Apache-2.0

## Contributing

Contributions are welcome! Please ensure your code follows the existing patterns and includes appropriate tests.

## Acknowledgments

- [Apache GraphAr](https://graphar.apache.org/) - The original GraphAr specification
- [Vortex](https://vortex.dev/) - The underlying columnar file format
- [Apache Arrow](https://arrow.apache.org/) - Memory format and compute library
