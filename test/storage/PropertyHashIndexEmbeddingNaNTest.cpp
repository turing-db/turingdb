#include <gtest/gtest.h>

#include <limits>
#include <memory>
#include <optional>
#include <vector>

#include "Graph.h"
#include "columns/ColumnConst.h"
#include "columns/ColumnVector.h"
#include "indexes/PropertyHashIndex.h"
#include "list/ListBuffer.h"
#include "list/ListContainer.h"
#include "list/ListView.h"
#include "map/MapBuffer.h"
#include "map/MapContainer.h"
#include "map/MapView.h"
#include "metadata/PropertyType.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"
#include "writers/GraphWriter.h"

#include "JobSystem.h"

using namespace db;

namespace {

using MapEntry = MapBuffer<>::MapKeyValuePair;
using ListItem = ListBuffer<>::ListItemVariant;
using Embedding = types::Embedding::Primitive;

constexpr float NAN_VALUE = std::numeric_limits<float>::quiet_NaN();

}

// A list or map property holding an embedding with a NaN is found by an equal key, as one
// holding a double NaN is: the index keys on the equivalence list and map == use.
class PropertyHashIndexEmbeddingNaNTest : public testing::Test {
protected:
    void SetUp() override {
        _graph = Graph::create();

        JobSystem jobSystem;
        jobSystem.init();
        GraphWriter writer(_graph.get(), &jobSystem);

        MapContainer maps;
        ListContainer lists;

        const std::vector<float> stored {NAN_VALUE, 1.0f};
        const NodeID node = writer.addNode({"Item"});

        const std::vector<MapEntry> entries = {{"e", Embedding {stored}}};
        writer.addNodeProperty<types::Map>(node, "attrs", maps.insert(entries));

        const std::vector<ListItem> elements = {Embedding {stored}};
        writer.addNodeProperty<types::List>(node, "tags", lists.insert(elements));

        writer.addNodeProperty<types::Embedding>(node, "vec", Embedding {stored});

        writer.submit();

        jobSystem.terminate();
    }

    template <SupportedType T>
    size_t countMatches(std::string_view propertyName, typename T::Primitive key) {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphView view = transaction.viewGraph();

        const std::optional<PropertyType> propertyType = view.metadata().propTypes().get(propertyName);
        EXPECT_TRUE(propertyType.has_value());

        PropertyHashIndex<T, NodeID> index("index", propertyType->_id);
        index.init(view);

        ColumnConst<typename T::Primitive> input;
        input.set(key);

        ColumnVector<NodeID> result;
        index.query(&input, &result);

        return result.size();
    }

    size_t countMapMatches(const std::vector<float>& floats) {
        MapBuffer<> buffer;
        const std::vector<MapEntry> entries = {{"e", Embedding {floats}}};

        return countMatches<types::Map>("attrs", buffer.insert(entries));
    }

    size_t countListMatches(const std::vector<float>& floats) {
        ListBuffer<> buffer;
        const std::vector<ListItem> elements = {Embedding {floats}};

        return countMatches<types::List>("tags", buffer.insert(elements));
    }

    size_t countEmbeddingMatches(const std::vector<float>& floats) {
        return countMatches<types::Embedding>("vec", Embedding {floats});
    }

    std::unique_ptr<Graph> _graph;
};

TEST_F(PropertyHashIndexEmbeddingNaNTest, findsAListHoldingAnEmbeddingWithNaN) {
    EXPECT_EQ(countListMatches({NAN_VALUE, 1.0f}), 1);
}

TEST_F(PropertyHashIndexEmbeddingNaNTest, findsAListHoldingAnEmbeddingWithAnotherNaNPayload) {
    EXPECT_EQ(countListMatches({-NAN_VALUE, 1.0f}), 1);
}

TEST_F(PropertyHashIndexEmbeddingNaNTest, doesNotFindAListHoldingAnEmbeddingWithANumberForTheNaN) {
    EXPECT_EQ(countListMatches({0.0f, 1.0f}), 0);
}

TEST_F(PropertyHashIndexEmbeddingNaNTest, findsAMapHoldingAnEmbeddingWithNaN) {
    EXPECT_EQ(countMapMatches({NAN_VALUE, 1.0f}), 1);
}

TEST_F(PropertyHashIndexEmbeddingNaNTest, findsAMapHoldingAnEmbeddingWithAnotherNaNPayload) {
    EXPECT_EQ(countMapMatches({-NAN_VALUE, 1.0f}), 1);
}

TEST_F(PropertyHashIndexEmbeddingNaNTest, doesNotFindAMapHoldingAnEmbeddingWithANumberForTheNaN) {
    EXPECT_EQ(countMapMatches({0.0f, 1.0f}), 0);
}

TEST_F(PropertyHashIndexEmbeddingNaNTest, findsAnEmbeddingWithNaN) {
    EXPECT_EQ(countEmbeddingMatches({NAN_VALUE, 1.0f}), 1);
}

TEST_F(PropertyHashIndexEmbeddingNaNTest, findsAnEmbeddingWithAnotherNaNPayload) {
    EXPECT_EQ(countEmbeddingMatches({-NAN_VALUE, 1.0f}), 1);
}

TEST_F(PropertyHashIndexEmbeddingNaNTest, doesNotFindAnEmbeddingWithANumberForTheNaN) {
    EXPECT_EQ(countEmbeddingMatches({0.0f, 1.0f}), 0);
}
