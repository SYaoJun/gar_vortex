use grapharv::info::{EdgeInfo, GraphInfo, VertexInfo};
use grapharv::Result;
use std::path::{Path, PathBuf};

/// Return the path to the pre-generated test fixture directory.
pub fn test_fixtures_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("testing")
}

/// Load the graph YAML info.
#[allow(dead_code)]
pub fn load_graph_info() -> Result<GraphInfo> {
    let path = test_fixtures_dir().join("test_graph.graph.yml");
    GraphInfo::load(&path)
}

/// Load the person vertex YAML info.
#[allow(dead_code)]
pub fn load_vertex_info() -> Result<VertexInfo> {
    let path = test_fixtures_dir()
        .join("test_graph")
        .join("person.vertex.yml");
    VertexInfo::load(&path)
}

/// Load the knows edge YAML info.
#[allow(dead_code)]
pub fn load_edge_info() -> Result<EdgeInfo> {
    let path = test_fixtures_dir()
        .join("test_graph")
        .join("person_knows_person.edge.yml");
    EdgeInfo::load(&path)
}
