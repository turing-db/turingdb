#include <gtest/gtest.h>

#include <limits>
#include <memory>
#include <string>
#include <vector>

#include "Graph.h"
#include "ID.h"
#include "ProcUtils.h"
#include "list/ListBuffer.h"
#include "list/ListContainer.h"
#include "map/MapBuffer.h"
#include "map/MapContainer.h"
#include "metadata/GraphMetadata.h"
#include "metadata/PropertyType.h"
#include "reader/GraphReader.h"
#include "versioning/Transaction.h"
#include "views/NodeView.h"
#include "writers/GraphWriter.h"

#include "JobSystem.h"

using namespace db;

namespace {

using MapEntry = MapBuffer<>::MapKeyValuePair;
using ListItem = ListBuffer<>::ListItemVariant;
using Embedding = types::Embedding::Primitive;

}

// An embedding's floats print as floats wherever the embedding sits: 0.1f is "0.1", not the
// "0.10000000149011612" of the double it widens to. JSON has no token for a float that is not
// finite, so one prints as null.
class EmbeddingJsonFormatTest : public testing::Test {
protected:
    void SetUp() override {
        _graph = Graph::create();

        JobSystem jobSystem;
        jobSystem.init();
        GraphWriter writer(_graph.get(), &jobSystem);

        MapContainer maps;
        ListContainer lists;

        _topLevel = writer.addNode({"Item"});
        writer.addNodeProperty<types::Embedding>(_topLevel, "vec", Embedding {_finite});

        _inList = writer.addNode({"Item"});
        const std::vector<ListItem> elements = {Embedding {_finite}};
        writer.addNodeProperty<types::List>(_inList, "tags", lists.insert(elements));

        _inMap = writer.addNode({"Item"});
        const std::vector<MapEntry> entries = {{"e", Embedding {_finite}}};
        writer.addNodeProperty<types::Map>(_inMap, "attrs", maps.insert(entries));

        _inNestedMap = writer.addNode({"Item"});
        const std::vector<MapEntry> nestedEntries = {{"e", Embedding {_finite}}};
        const std::vector<ListItem> nestedElements = {maps.insert(nestedEntries)};
        writer.addNodeProperty<types::List>(_inNestedMap, "tags", lists.insert(nestedElements));

        _nonFinite = writer.addNode({"Item"});
        writer.addNodeProperty<types::Embedding>(_nonFinite, "vec", Embedding {_nonFiniteFloats});
        const std::vector<ListItem> nonFiniteElements = {Embedding {_nonFiniteFloats}};
        writer.addNodeProperty<types::List>(_nonFinite, "tags", lists.insert(nonFiniteElements));
        const std::vector<MapEntry> nonFiniteEntries = {{"e", Embedding {_nonFiniteFloats}}};
        writer.addNodeProperty<types::Map>(_nonFinite, "attrs", maps.insert(nonFiniteEntries));

        writer.submit();

        jobSystem.terminate();
    }

    void encodeNode(NodeID node, std::string& out) {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        const GraphMetadata& metadata = reader.getMetadata();
        const NodeView view = reader.getNodeView(node);

        ProcUtils::encodeProperties(view.properties(), metadata.propTypes(), out);
    }

    const std::vector<float> _finite {0.1f, 3.3f};
    const std::vector<float> _nonFiniteFloats {std::numeric_limits<float>::quiet_NaN(),
                                               std::numeric_limits<float>::infinity()};

    std::unique_ptr<Graph> _graph;
    NodeID _topLevel {0};
    NodeID _inList {0};
    NodeID _inMap {0};
    NodeID _inNestedMap {0};
    NodeID _nonFinite {0};
};

TEST_F(EmbeddingJsonFormatTest, printsATopLevelEmbeddingsFloatsAsFloats) {
    std::string out;
    encodeNode(_topLevel, out);

    EXPECT_EQ(out, R"({"vec":[0.1,3.3]})");
}

TEST_F(EmbeddingJsonFormatTest, printsTheFloatsOfAnEmbeddingInAListAsFloats) {
    std::string out;
    encodeNode(_inList, out);

    EXPECT_EQ(out, R"({"tags":[[0.1,3.3]]})");
}

TEST_F(EmbeddingJsonFormatTest, printsTheFloatsOfAnEmbeddingInAMapAsFloats) {
    std::string out;
    encodeNode(_inMap, out);

    EXPECT_EQ(out, R"({"attrs":{"e":[0.1,3.3]}})");
}

TEST_F(EmbeddingJsonFormatTest, printsTheFloatsOfAnEmbeddingInAMapInAListAsFloats) {
    std::string out;
    encodeNode(_inNestedMap, out);

    EXPECT_EQ(out, R"({"tags":[{"e":[0.1,3.3]}]})");
}

TEST_F(EmbeddingJsonFormatTest, printsNonFiniteFloatsAsNullWhereverTheEmbeddingSits) {
    std::string out;
    encodeNode(_nonFinite, out);

    EXPECT_EQ(out, R"({"attrs":{"e":[null,null]},"tags":[[null,null]],"vec":[null,null]})");
}
