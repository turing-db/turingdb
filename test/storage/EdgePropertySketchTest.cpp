#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <memory>
#include <optional>
#include <string_view>

#include "Graph.h"
#include "HyperLogLog.h"
#include "JobSystem.h"
#include "datapart/DataPart.h"
#include "datapart/EdgeRecord.h"
#include "mergers/DataPartMerger.h"
#include "metadata/GraphMetadata.h"
#include "reader/GraphReader.h"
#include "versioning/CommitBuilder.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"
#include "writers/DataPartBuilder.h"
#include "writers/GraphWriter.h"

#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

// The sketch a part holds for the values of property on the edges of one type
const HyperLogLog* findSketch(const DataPart& part,
                              const GraphMetadata& metadata,
                              std::string_view property,
                              std::string_view edgeType) {
    const std::optional<PropertyType> propertyType = metadata.propTypes().get(property);
    const std::optional<EdgeTypeID> edgeTypeID = metadata.edgeTypes().get(edgeType);
    if (!propertyType || !edgeTypeID) {
        ADD_FAILURE() << "The graph lacks the property " << property << " or the edge type " << edgeType;
        return nullptr;
    }

    const EdgePropertySketches& sketches = part.edgePropertySketches();
    const auto propertyIt = sketches.find(propertyType->_id);
    if (propertyIt == sketches.end()) {
        return nullptr;
    }

    const EdgeTypeSketches& edgeTypeSketches = propertyIt->second;
    const auto sketchIt = edgeTypeSketches.find(*edgeTypeID);
    if (sketchIt == edgeTypeSketches.end()) {
        return nullptr;
    }

    return &sketchIt->second._distinctValues;
}

size_t countDistinct(const DataPart& part,
                     const GraphMetadata& metadata,
                     std::string_view property,
                     std::string_view edgeType) {
    const HyperLogLog* sketch = findSketch(part, metadata, property, edgeType);
    return sketch ? sketch->getDistinct() : 0;
}

}

class EdgePropertySketchTest : public TuringTest {
protected:
    void initialize() override {
        _jobSystem = std::make_unique<JobSystem>();
        _jobSystem->init();

        _graph = Graph::create();
    }

    void terminate() override {
        _jobSystem->terminate();
    }

    void addEdge(GraphWriter& writer, std::string_view edgeType, NodeID source, NodeID target, int64_t since) {
        const EdgeRecord edge = writer.addEdge(edgeType, source, target);
        writer.addEdgeProperty<types::Int64>(edge, "since", int64_t {since});
    }

    std::unique_ptr<JobSystem> _jobSystem;
    std::unique_ptr<Graph> _graph;
};

TEST_F(EdgePropertySketchTest, sketchesEachEdgeTypeApart) {
    GraphWriter writer(_graph.get(), _jobSystem.get());
    const NodeID alice = writer.addNode({"Person"});
    const NodeID bob = writer.addNode({"Person"});
    const NodeID acme = writer.addNode({"Company"});

    addEdge(writer, "KNOWS", alice, bob, 2001);
    addEdge(writer, "KNOWS", bob, alice, 2001);
    addEdge(writer, "KNOWS", alice, alice, 2002);
    addEdge(writer, "WORKS_AT", alice, acme, 2002);
    addEdge(writer, "WORKS_AT", bob, acme, 2003);
    addEdge(writer, "WORKS_AT", acme, acme, 2004);
    ASSERT_TRUE(writer.submit());

    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const GraphMetadata& metadata = reader.getMetadata();
    ASSERT_EQ(reader.dataparts().size(), 1);
    const DataPart& part = *reader.dataparts().back();

    EXPECT_EQ(countDistinct(part, metadata, "since", "KNOWS"), 2);
    EXPECT_EQ(countDistinct(part, metadata, "since", "WORKS_AT"), 3);

    HyperLogLog everyEdge = *findSketch(part, metadata, "since", "KNOWS");
    everyEdge.merge(*findSketch(part, metadata, "since", "WORKS_AT"));
    EXPECT_EQ(everyEdge.getDistinct(), 4);
}

TEST_F(EdgePropertySketchTest, sketchesValuesWrittenOnEdgesOfEarlierParts) {
    GraphWriter writer(_graph.get(), _jobSystem.get());
    const NodeID alice = writer.addNode({"Person"});
    const NodeID bob = writer.addNode({"Person"});
    const EdgeRecord knows = writer.addEdge("KNOWS", alice, bob);
    writer.addEdgeProperty<types::Int64>(knows, "since", int64_t {2001});
    ASSERT_TRUE(writer.commit());

    writer.addEdgeProperty<types::Int64>(knows, "since", int64_t {1999});
    addEdge(writer, "WORKS_WITH", bob, alice, 2010);
    ASSERT_TRUE(writer.submit());

    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const GraphMetadata& metadata = reader.getMetadata();
    ASSERT_EQ(reader.dataparts().size(), 2);
    const DataPart& part = *reader.dataparts().back();

    EXPECT_EQ(countDistinct(part, metadata, "since", "KNOWS"), 1);
    EXPECT_EQ(countDistinct(part, metadata, "since", "WORKS_WITH"), 1);
}

TEST_F(EdgePropertySketchTest, mergedPartSketchesTheUnion) {
    GraphWriter writer(_graph.get(), _jobSystem.get());
    const NodeID alice = writer.addNode({"Person"});
    const NodeID bob = writer.addNode({"Person"});
    addEdge(writer, "KNOWS", alice, bob, 2001);
    addEdge(writer, "LIKES", alice, bob, 2001);
    ASSERT_TRUE(writer.commit());

    addEdge(writer, "KNOWS", bob, alice, 2001);
    addEdge(writer, "KNOWS", bob, bob, 2005);
    addEdge(writer, "LIKES", bob, alice, 2006);
    ASSERT_TRUE(writer.commit());

    CommitBuilder* commitBuilder = writer.openWriteTransaction().commitBuilder();
    ASSERT_EQ(commitBuilder->commitData().allDataparts().size(), 2);

    const DataPartMerger merger(&commitBuilder->commitData(), commitBuilder->metadata());
    std::unique_ptr<DataPartBuilder> dataPartBuilder = merger.merge(commitBuilder->commitData().allDataparts());

    const GraphView view = commitBuilder->viewGraph();
    DataPart merged(0, 0);
    ASSERT_TRUE(merged.load(view, *_jobSystem, *dataPartBuilder));

    const GraphMetadata& metadata = view.metadata();
    EXPECT_EQ(countDistinct(merged, metadata, "since", "KNOWS"), 2);
    EXPECT_EQ(countDistinct(merged, metadata, "since", "LIKES"), 2);
}

// Two changes made side by side each create an edge type, so the one submitted second is
// rebased and its part's sketches take the IDs main gave its edge types and property types
TEST_F(EdgePropertySketchTest, rebasedPartKeepsItsSketches) {
    GraphWriter robots(_graph.get(), _jobSystem.get());
    const NodeID robot = robots.addNode({"Robot"});
    const NodeID factory = robots.addNode({"Factory"});
    addEdge(robots, "BUILDS", factory, robot, 1980);
    addEdge(robots, "BUILDS", factory, factory, 1990);
    ASSERT_TRUE(robots.commit());

    GraphWriter planets(_graph.get(), _jobSystem.get());
    const NodeID mars = planets.addNode({"Planet"});
    const NodeID phobos = planets.addNode({"Moon"});
    const EdgeRecord orbits = planets.addEdge("ORBITS", phobos, mars);
    planets.addEdgeProperty<types::Double>(orbits, "period", 0.319);
    ASSERT_TRUE(planets.submit());

    ASSERT_TRUE(robots.submit());

    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const GraphMetadata& metadata = reader.getMetadata();
    ASSERT_EQ(reader.dataparts().size(), 3);
    const DataPart& robotPart = *reader.dataparts()[1];

    EXPECT_EQ(countDistinct(robotPart, metadata, "since", "BUILDS"), 2);
    EXPECT_EQ(findSketch(robotPart, metadata, "period", "ORBITS"), nullptr);
}
