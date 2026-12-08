#include "TuringTest.h"

#include <stdint.h>
#include <algorithm>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "Graph.h"
#include "JobSystem.h"
#include "Path.h"
#include "comparators/GraphComparator.h"
#include "dump/GraphDumper.h"
#include "dump/GraphLoader.h"
#include "list/ListContainer.h"
#include "list/ListView.h"
#include "map/MapContainer.h"
#include "map/MapView.h"
#include "metadata/GraphMetadata.h"
#include "metadata/PropertyNull.h"
#include "metadata/PropertyType.h"
#include "metadata/PropertyTypeMap.h"
#include "reader/GraphReader.h"
#include "versioning/Tombstones.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"
#include "writers/GraphWriter.h"

using namespace db;
using namespace turing::test;

namespace {

using ListItem = ListContainer::ListItemVariant;
using MapEntry = MapContainer::MapKeyValuePair;

constexpr size_t BATCH_COUNT = 3;
constexpr size_t NODES_PER_BATCH = 10;
constexpr size_t CHAIN_LENGTH = 6;
constexpr size_t EDGES_PER_BATCH = CHAIN_LENGTH - 1;
constexpr size_t NODE_COUNT = BATCH_COUNT * NODES_PER_BATCH;
constexpr size_t EDGE_COUNT = BATCH_COUNT * EDGES_PER_BATCH;

constexpr size_t DOOMED_LIST_NODE = 7;
constexpr size_t DOOMED_MAP_NODE = 18;
constexpr size_t DOOMED_HOPS_EDGE = 8;
constexpr size_t DOOMED_LINK_EDGE = 14;

const std::vector<size_t> DELETED_NODES = {6, DOOMED_LIST_NODE, DOOMED_MAP_NODE, 29};
const std::vector<size_t> DELETED_EDGES = {1, DOOMED_HOPS_EDGE, DOOMED_LINK_EDGE};

const std::vector<size_t> LATE_NODES = {0, 3, 12};
const std::vector<size_t> LATE_EDGES = {0, 7};

bool contains(const std::vector<size_t>& indices, size_t index) {
    return std::find(indices.begin(), indices.end(), index) != indices.end();
}

bool hasTags(size_t node) {
    return node % 4 != 3;
}

bool hasAttributes(size_t node) {
    return node % 5 != 4;
}

bool hasHops(size_t edge) {
    return edge % 3 != 2;
}

void survivors(size_t count, const std::vector<size_t>& deleted, std::vector<size_t>& kept) {
    for (size_t index = 0; index < count; index++) {
        if (!contains(deleted, index)) {
            kept.push_back(index);
        }
    }
}

template <typename View>
void expectAbsent(std::optional<const View*> stored, const std::string& what) {
    ASSERT_TRUE(stored.has_value()) << what;
    EXPECT_EQ(*stored, nullptr) << what;
}

template <typename View>
void expectValue(std::optional<const View*> stored, bool present, View expected, const std::string& what) {
    if (!present) {
        expectAbsent(stored, what);
    } else {
        ASSERT_TRUE(stored.has_value()) << what;
        ASSERT_NE(*stored, nullptr) << what;
        EXPECT_TRUE(**stored == expected) << what;
    }
}

}

class CollectionDumpLoadMergeTest : public TuringTest {
protected:
    void initialize() override {
        _jobSystem = std::make_unique<JobSystem>();
        _jobSystem->init();

        _nodeNames.reserve(NODE_COUNT);
        for (size_t node = 0; node < NODE_COUNT; node++) {
            _nodeNames.push_back("node_" + std::to_string(node));
        }

        _edgeNames.reserve(EDGE_COUNT);
        for (size_t edge = 0; edge < EDGE_COUNT; edge++) {
            _edgeNames.push_back("edge_" + std::to_string(edge));
        }
    }

    void terminate() override {
        _jobSystem->terminate();
    }

    ListView buildTags(size_t node, ListContainer& lists) const {
        if (node % 7 == 0) {
            return lists.insert(std::vector<ListItem> {});
        }

        const std::vector<ListItem> innerItems = {static_cast<int64_t>(node)};
        const ListView innerList = lists.insert(innerItems);

        const std::vector<MapEntry> innerEntries = {{"k", static_cast<int64_t>(node)}};
        const MapView innerMap = lists.getMaps().insert(innerEntries);

        const std::vector<ListItem> items = {static_cast<int64_t>(node),
                                             static_cast<double>(node) + 0.25,
                                             types::String::Primitive {_nodeNames[node]},
                                             types::Bool::Primitive {node % 2 == 0},
                                             PropertyNull {},
                                             innerList,
                                             innerMap};
        return lists.insert(items);
    }

    MapView buildAttributes(size_t node, MapContainer& maps) const {
        if (node % 7 == 1) {
            return maps.insert(std::vector<MapEntry> {});
        }

        const std::vector<ListItem> listItems = {static_cast<int64_t>(node), static_cast<int64_t>(node + 1)};
        const ListView list = maps.getLists().insert(listItems);

        const std::vector<MapEntry> innerEntries = {{"deep", static_cast<int64_t>(node)}};
        const MapView inner = maps.insert(innerEntries);

        const std::vector<MapEntry> entries = {{"inner", inner},
                                               {"list", list},
                                               {"n", static_cast<int64_t>(node)},
                                               {"name", types::String::Primitive {_nodeNames[node]}}};
        return maps.insert(entries);
    }

    ListView buildHops(size_t edge, ListContainer& lists) const {
        const std::vector<ListItem> items = {static_cast<int64_t>(edge),
                                             types::String::Primitive {_edgeNames[edge]}};
        return lists.insert(items);
    }

    MapView buildLink(size_t edge, MapContainer& maps) const {
        const size_t batch = edge / EDGES_PER_BATCH;
        const size_t source = batch * NODES_PER_BATCH + edge % EDGES_PER_BATCH;

        const std::vector<MapEntry> entries = {{"from", static_cast<int64_t>(source)},
                                               {"to", static_cast<int64_t>(source + 1)}};
        return maps.insert(entries);
    }

    void writeBatch(Graph* graph, size_t batch) {
        GraphWriter writer(graph, _jobSystem.get());
        ListContainer lists;
        MapContainer maps;

        for (size_t offset = 0; offset < NODES_PER_BATCH; offset++) {
            const size_t node = batch * NODES_PER_BATCH + offset;
            const NodeID nodeID = writer.addNode({"Item"});
            writer.addNodeProperty<types::Int64>(nodeID, "idx", static_cast<int64_t>(node));

            if (hasTags(node)) {
                writer.addNodeProperty<types::List>(nodeID, "tags", buildTags(node, lists));
            }

            if (hasAttributes(node)) {
                writer.addNodeProperty<types::Map>(nodeID, "attrs", buildAttributes(node, maps));
            }

            if (node == DOOMED_LIST_NODE) {
                writer.addNodeProperty<types::List>(nodeID, "doomedList", buildTags(node, lists));
            } else if (node == DOOMED_MAP_NODE) {
                writer.addNodeProperty<types::Map>(nodeID, "doomedMap", buildAttributes(node, maps));
            }

            _nodeIDs.push_back(nodeID);
        }

        for (size_t offset = 0; offset < EDGES_PER_BATCH; offset++) {
            const size_t edge = batch * EDGES_PER_BATCH + offset;
            const size_t source = batch * NODES_PER_BATCH + offset;
            const EdgeRecord record = writer.addEdge("NEXT", _nodeIDs[source], _nodeIDs[source + 1]);
            writer.addEdgeProperty<types::Int64>(record, "eidx", static_cast<int64_t>(edge));

            if (hasHops(edge)) {
                writer.addEdgeProperty<types::List>(record, "hops", buildHops(edge, lists));
            }

            writer.addEdgeProperty<types::Map>(record, "link", buildLink(edge, maps));

            if (edge == DOOMED_HOPS_EDGE) {
                writer.addEdgeProperty<types::List>(record, "doomedHops", buildHops(edge, lists));
            } else if (edge == DOOMED_LINK_EDGE) {
                writer.addEdgeProperty<types::Map>(record, "doomedLink", buildLink(edge, maps));
            }

            _edgeRecords.push_back(record);
        }

        if (batch == BATCH_COUNT - 1) {
            for (const size_t node : LATE_NODES) {
                writer.addNodeProperty<types::List>(_nodeIDs[node], "lateList", buildTags(node, lists));
            }

            for (const size_t edge : LATE_EDGES) {
                writer.addEdgeProperty<types::Map>(_edgeRecords[edge], "lateMap", buildAttributes(edge, maps));
            }
        }

        ASSERT_TRUE(writer.submit());
    }

    void deleteEntities(Graph* graph) {
        std::unordered_map<size_t, NodeID> nodeIDs;
        std::unordered_map<size_t, EdgeID> edgeIDs;
        {
            const FrozenCommitTx transaction = graph->openTransaction();
            const GraphReader reader = transaction.readGraph();
            const GraphMetadata& metadata = reader.getMetadata();
            const PropertyTypeMap& propertyTypes = metadata.propTypes();

            const std::optional<PropertyType> nodeIndex = propertyTypes.get("idx");
            const std::optional<PropertyType> edgeIndex = propertyTypes.get("eidx");
            ASSERT_TRUE(nodeIndex.has_value());
            ASSERT_TRUE(edgeIndex.has_value());

            for (auto it = reader.scanNodeProperties<types::Int64>(nodeIndex->_id).begin(); it.isValid(); it.next()) {
                nodeIDs.emplace(static_cast<size_t>(it.get()), it.getCurrentNodeID());
            }

            for (auto it = reader.scanEdgeProperties<types::Int64>(edgeIndex->_id).begin(); it.isValid(); it.next()) {
                edgeIDs.emplace(static_cast<size_t>(it.get()), it.getCurrentEdgeID());
            }
        }

        GraphWriter writer(graph, _jobSystem.get());
        for (const size_t node : DELETED_NODES) {
            writer.deleteNode(nodeIDs.at(node));
        }

        for (const size_t edge : DELETED_EDGES) {
            writer.deleteEdge(edgeIDs.at(edge));
        }

        ASSERT_TRUE(writer.submit());
    }

    void writeGraph(Graph* graph) {
        for (size_t batch = 0; batch < BATCH_COUNT; batch++) {
            writeBatch(graph, batch);
        }

        deleteEntities(graph);
    }

    void mergeDataParts(Graph* graph) {
        const auto merged = graph->mergeDataParts(*_jobSystem);
        ASSERT_TRUE(merged);
    }

    void dumpAndLoad(const Graph* graph, const fs::Path& path, Graph* loaded) {
        const auto dumped = GraphDumper::dump(graph, path);
        ASSERT_TRUE(dumped) << dumped.error().fmtMessage();

        const auto loadResult = GraphLoader::load(loaded, path);
        ASSERT_TRUE(loadResult) << loadResult.error().fmtMessage();

        EXPECT_TRUE(GraphComparator::same(*graph, *loaded));
    }

    void expectValues(const Graph* graph) {
        const FrozenCommitTx transaction = graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        const GraphMetadata& metadata = reader.getMetadata();
        const PropertyTypeMap& propertyTypes = metadata.propTypes();
        const GraphView& view = reader.getView();
        const Tombstones& tombstones = view.tombstones();

        const std::optional<PropertyType> nodeIndex = propertyTypes.get("idx");
        const std::optional<PropertyType> tags = propertyTypes.get("tags");
        const std::optional<PropertyType> attributes = propertyTypes.get("attrs");
        const std::optional<PropertyType> doomedList = propertyTypes.get("doomedList");
        const std::optional<PropertyType> doomedMap = propertyTypes.get("doomedMap");
        const std::optional<PropertyType> edgeIndex = propertyTypes.get("eidx");
        const std::optional<PropertyType> hops = propertyTypes.get("hops");
        const std::optional<PropertyType> link = propertyTypes.get("link");
        const std::optional<PropertyType> doomedHops = propertyTypes.get("doomedHops");
        const std::optional<PropertyType> doomedLink = propertyTypes.get("doomedLink");
        const std::optional<PropertyType> lateList = propertyTypes.get("lateList");
        const std::optional<PropertyType> lateMap = propertyTypes.get("lateMap");
        ASSERT_TRUE(nodeIndex.has_value());
        ASSERT_TRUE(tags.has_value());
        ASSERT_TRUE(attributes.has_value());
        ASSERT_TRUE(doomedList.has_value());
        ASSERT_TRUE(doomedMap.has_value());
        ASSERT_TRUE(edgeIndex.has_value());
        ASSERT_TRUE(hops.has_value());
        ASSERT_TRUE(link.has_value());
        ASSERT_TRUE(doomedHops.has_value());
        ASSERT_TRUE(doomedLink.has_value());
        ASSERT_TRUE(lateList.has_value());
        ASSERT_TRUE(lateMap.has_value());

        ListContainer lists;
        MapContainer maps;

        std::vector<size_t> seenNodes;
        for (auto it = reader.scanNodeProperties<types::Int64>(nodeIndex->_id).begin(); it.isValid(); it.next()) {
            const size_t node = static_cast<size_t>(it.get());
            const NodeID nodeID = it.getCurrentNodeID();
            ASSERT_LT(node, NODE_COUNT);
            if (tombstones.containsNode(nodeID)) {
                continue;
            }

            const std::string what = "node " + std::to_string(node);
            seenNodes.push_back(node);

            expectValue(reader.tryGetNodeProperty<types::List>(tags->_id, nodeID),
                        hasTags(node),
                        buildTags(node, lists),
                        what);
            expectValue(reader.tryGetNodeProperty<types::Map>(attributes->_id, nodeID),
                        hasAttributes(node),
                        buildAttributes(node, maps),
                        what);

            expectAbsent(reader.tryGetNodeProperty<types::List>(doomedList->_id, nodeID), what);
            expectAbsent(reader.tryGetNodeProperty<types::Map>(doomedMap->_id, nodeID), what);

            expectValue(reader.tryGetNodeProperty<types::List>(lateList->_id, nodeID),
                        contains(LATE_NODES, node),
                        buildTags(node, lists),
                        what);
        }

        std::vector<size_t> seenEdges;
        for (auto it = reader.scanEdgeProperties<types::Int64>(edgeIndex->_id).begin(); it.isValid(); it.next()) {
            const size_t edge = static_cast<size_t>(it.get());
            const EdgeID edgeID = it.getCurrentEdgeID();
            ASSERT_LT(edge, EDGE_COUNT);
            if (tombstones.containsEdge(edgeID)) {
                continue;
            }

            const std::string what = "edge " + std::to_string(edge);
            seenEdges.push_back(edge);

            expectValue(reader.tryGetEdgeProperty<types::List>(hops->_id, edgeID),
                        hasHops(edge),
                        buildHops(edge, lists),
                        what);
            expectValue(reader.tryGetEdgeProperty<types::Map>(link->_id, edgeID),
                        true,
                        buildLink(edge, maps),
                        what);

            expectAbsent(reader.tryGetEdgeProperty<types::List>(doomedHops->_id, edgeID), what);
            expectAbsent(reader.tryGetEdgeProperty<types::Map>(doomedLink->_id, edgeID), what);

            expectValue(reader.tryGetEdgeProperty<types::Map>(lateMap->_id, edgeID),
                        contains(LATE_EDGES, edge),
                        buildAttributes(edge, maps),
                        what);
        }

        std::vector<size_t> keptNodes;
        survivors(NODE_COUNT, DELETED_NODES, keptNodes);
        std::sort(seenNodes.begin(), seenNodes.end());
        EXPECT_EQ(seenNodes, keptNodes);

        std::vector<size_t> keptEdges;
        survivors(EDGE_COUNT, DELETED_EDGES, keptEdges);
        std::sort(seenEdges.begin(), seenEdges.end());
        EXPECT_EQ(seenEdges, keptEdges);
    }

    std::unique_ptr<JobSystem> _jobSystem;
    std::vector<std::string> _nodeNames;
    std::vector<std::string> _edgeNames;
    std::vector<NodeID> _nodeIDs;
    std::vector<EdgeRecord> _edgeRecords;
};

TEST_F(CollectionDumpLoadMergeTest, mergedListsAndMapsSurviveDumpAndLoad) {
    auto graph = Graph::create("collections", fs::Path {_outDir} / "original");
    writeGraph(graph.get());
    expectValues(graph.get());

    mergeDataParts(graph.get());
    expectValues(graph.get());

    auto loaded = Graph::create();
    dumpAndLoad(graph.get(), fs::Path {_outDir} / "merged-dump", loaded.get());
    expectValues(loaded.get());
}

TEST_F(CollectionDumpLoadMergeTest, loadedListsAndMapsSurviveMergeAndDump) {
    auto graph = Graph::create("collections", fs::Path {_outDir} / "original");
    writeGraph(graph.get());

    auto loaded = Graph::create();
    dumpAndLoad(graph.get(), fs::Path {_outDir} / "unmerged-dump", loaded.get());
    expectValues(loaded.get());

    mergeDataParts(loaded.get());
    expectValues(loaded.get());

    auto reloaded = Graph::create();
    dumpAndLoad(loaded.get(), fs::Path {_outDir} / "unmerged-dump", reloaded.get());
    expectValues(reloaded.get());
}

int main(int argc, char** argv) {
    return turingTestMain(argc, argv);
}
