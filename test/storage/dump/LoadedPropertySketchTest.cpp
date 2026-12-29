#include "TuringTest.h"

#include <stddef.h>
#include <stdint.h>

#include <memory>

#include "dump/GraphDumper.h"
#include "dump/GraphLoader.h"
#include "Graph.h"
#include "HyperLogLog.h"
#include "JobSystem.h"
#include "Path.h"
#include "TuringException.h"
#include "datapart/DataPart.h"
#include "datapart/EdgeRecord.h"
#include "metadata/GraphMetadata.h"
#include "reader/GraphReader.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"
#include "writers/GraphWriter.h"

using namespace db;
using namespace turing::test;

namespace {

void expectSameSketches(const NodePropertySketches& original, const NodePropertySketches& loaded, size_t partIndex) {
    ASSERT_EQ(original.size(), loaded.size()) << "part " << partIndex;

    for (const auto& [ptID, originalSketches] : original) {
        const auto loadedIt = loaded.find(ptID);
        ASSERT_NE(loadedIt, loaded.end()) << "part " << partIndex << ", property " << ptID.getValue();

        const LabelSetSketches& loadedSketches = loadedIt->second;
        ASSERT_EQ(originalSketches.size(), loadedSketches.size()) << "part " << partIndex << ", property " << ptID.getValue();

        for (const auto& [labelset, sketch] : originalSketches) {
            const auto sketchIt = loadedSketches.find(labelset);
            ASSERT_NE(sketchIt, loadedSketches.end()) << "part " << partIndex << ", property " << ptID.getValue();
            EXPECT_EQ(sketch._distinctValues.getDistinct(), sketchIt->second._distinctValues.getDistinct()) << "part " << partIndex << ", property " << ptID.getValue();
            EXPECT_TRUE(sketch._mostCommonValues == sketchIt->second._mostCommonValues) << "part " << partIndex << ", property " << ptID.getValue();
        }
    }
}

void expectSameSketches(const EdgePropertySketches& original, const EdgePropertySketches& loaded, size_t partIndex) {
    ASSERT_EQ(original.size(), loaded.size()) << "part " << partIndex;

    for (const auto& [ptID, originalSketches] : original) {
        const auto loadedIt = loaded.find(ptID);
        ASSERT_NE(loadedIt, loaded.end()) << "part " << partIndex << ", property " << ptID.getValue();

        const EdgeTypeSketches& loadedSketches = loadedIt->second;
        ASSERT_EQ(originalSketches.size(), loadedSketches.size()) << "part " << partIndex << ", property " << ptID.getValue();

        for (const auto& [edgeTypeID, sketch] : originalSketches) {
            const auto sketchIt = loadedSketches.find(edgeTypeID);
            ASSERT_NE(sketchIt, loadedSketches.end()) << "part " << partIndex << ", edge type " << edgeTypeID.getValue();
            EXPECT_EQ(sketch._distinctValues.getDistinct(), sketchIt->second._distinctValues.getDistinct()) << "part " << partIndex << ", edge type " << edgeTypeID.getValue();
            EXPECT_TRUE(sketch._mostCommonValues == sketchIt->second._mostCommonValues) << "part " << partIndex << ", edge type " << edgeTypeID.getValue();
        }
    }
}

size_t countSketches(const NodePropertySketches& sketches) {
    size_t count = 0;
    for (const auto& [ptID, labelsetSketches] : sketches) {
        count += labelsetSketches.size();
    }

    return count;
}

size_t countSketches(const EdgePropertySketches& sketches) {
    size_t count = 0;
    for (const auto& [ptID, edgeTypeSketches] : sketches) {
        count += edgeTypeSketches.size();
    }

    return count;
}

}

class LoadedPropertySketchTest : public TuringTest {
protected:
    void initialize() override {
        _jobSystem = std::make_unique<JobSystem>();
        _jobSystem->init();

        _dumpPath = fs::Path {_outDir} / "dump";
        _graph = Graph::create("sketched", fs::Path {_outDir} / "sketched");
    }

    void terminate() override {
        _jobSystem->terminate();
    }

    void dumpAndExpectSameSketches() {
        const auto dumpRes = GraphDumper::dump(_graph.get(), _dumpPath);
        if (!dumpRes) {
            throw TuringException("Failed to dump graph:\n" + dumpRes.error().fmtMessage());
        }

        std::unique_ptr<Graph> loadedGraph = Graph::create();
        const auto loadRes = GraphLoader::load(loadedGraph.get(), _dumpPath);
        ASSERT_TRUE(loadRes) << loadRes.error().fmtMessage();

        const FrozenCommitTx originalTransaction = _graph->openTransaction();
        const FrozenCommitTx loadedTransaction = loadedGraph->openTransaction();
        const GraphReader original = originalTransaction.readGraph();
        const GraphReader loaded = loadedTransaction.readGraph();

        const DataPartSpan originalParts = original.dataparts();
        const DataPartSpan loadedParts = loaded.dataparts();
        ASSERT_EQ(originalParts.size(), loadedParts.size());

        for (size_t i = 0; i < originalParts.size(); i++) {
            expectSameSketches(originalParts[i]->nodePropertySketches(), loadedParts[i]->nodePropertySketches(), i);
            expectSameSketches(originalParts[i]->edgePropertySketches(), loadedParts[i]->edgePropertySketches(), i);
        }
    }

    std::unique_ptr<JobSystem> _jobSystem;
    fs::Path _dumpPath;
    std::unique_ptr<Graph> _graph;
};

TEST_F(LoadedPropertySketchTest, rebuildsTheSketchesOfEveryPart) {
    GraphWriter writer(_graph.get(), _jobSystem.get());
    const NodeID alice = writer.addNode({"Person"});
    const NodeID bob = writer.addNode({"Person", "Employee"});
    const NodeID carol = writer.addNode({"Person", "Employee"});
    writer.addNodeProperty<types::String>(alice, "name", "Alice");
    writer.addNodeProperty<types::String>(bob, "name", "Bob");
    writer.addNodeProperty<types::String>(carol, "name", "Carol");
    writer.addNodeProperty<types::Int64>(alice, "age", int64_t {30});

    const EdgeRecord knows = writer.addEdge("KNOWS", alice, bob);
    const EdgeRecord worksWith = writer.addEdge("WORKS_WITH", bob, carol);
    writer.addEdgeProperty<types::Int64>(knows, "since", int64_t {2001});
    writer.addEdgeProperty<types::Int64>(worksWith, "since", int64_t {2005});
    ASSERT_TRUE(writer.commit());

    writer.addNodeProperty<types::String>(bob, "name", "Robert");
    writer.addNodeProperty<types::Int64>(alice, "age", int64_t {31});
    writer.addEdgeProperty<types::Int64>(knows, "since", int64_t {1999});

    const NodeID dave = writer.addNode({"Person"});
    writer.addNodeProperty<types::String>(dave, "name", "Dave");
    const EdgeRecord daveKnows = writer.addEdge("KNOWS", dave, alice);
    writer.addEdgeProperty<types::Int64>(daveKnows, "since", int64_t {2010});
    ASSERT_TRUE(writer.commit());

    writer.addNodeProperty<types::String>(carol, "name", "Caroline");
    writer.addEdgeProperty<types::Int64>(worksWith, "since", int64_t {2006});
    writer.addEdgeProperty<types::Int64>(daveKnows, "since", int64_t {2012});
    ASSERT_TRUE(writer.submit());

    {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        const DataPartSpan parts = reader.dataparts();
        ASSERT_EQ(parts.size(), 3);

        EXPECT_EQ(countSketches(parts[1]->nodePropertySketches()), 3);
        EXPECT_EQ(countSketches(parts[1]->edgePropertySketches()), 1);
        EXPECT_EQ(countSketches(parts[2]->nodePropertySketches()), 1);
        EXPECT_EQ(countSketches(parts[2]->edgePropertySketches()), 2);
    }

    dumpAndExpectSameSketches();
}

int main(int argc, char** argv) {
    return turingTestMain(argc, argv);
}
