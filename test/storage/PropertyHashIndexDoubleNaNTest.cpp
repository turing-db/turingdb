#include <gtest/gtest.h>

#include <limits>
#include <memory>
#include <optional>

#include "Graph.h"
#include "columns/ColumnConst.h"
#include "columns/ColumnVector.h"
#include "indexes/PropertyHashIndex.h"
#include "metadata/PropertyType.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"
#include "writers/GraphWriter.h"

#include "JobSystem.h"

using namespace db;

namespace {

constexpr double NAN_VALUE = std::numeric_limits<double>::quiet_NaN();

}

class PropertyHashIndexDoubleNaNTest : public testing::Test {
protected:
    void SetUp() override {
        _graph = Graph::create();

        JobSystem jobSystem;
        jobSystem.init();
        GraphWriter writer(_graph.get(), &jobSystem);

        const NodeID notANumber = writer.addNode({"Item"});
        writer.addNodeProperty<types::Double>(notANumber, "ratio", std::numeric_limits<double>::quiet_NaN());

        const NodeID zero = writer.addNode({"Item"});
        writer.addNodeProperty<types::Double>(zero, "ratio", 0.0);

        writer.submit();

        jobSystem.terminate();
    }

    size_t countMatches(double key) {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphView view = transaction.viewGraph();

        const std::optional<PropertyType> propertyType = view.metadata().propTypes().get("ratio");
        EXPECT_TRUE(propertyType.has_value());

        PropertyHashIndex<types::Double, NodeID> index("index", propertyType->_id);
        index.init(view);

        ColumnConst<double> input;
        input.set(key);

        ColumnVector<NodeID> result;
        index.query(&input, &result);

        return result.size();
    }

    std::unique_ptr<Graph> _graph;
};

TEST_F(PropertyHashIndexDoubleNaNTest, findsADoubleHoldingNaN) {
    EXPECT_EQ(countMatches(NAN_VALUE), 1);
}

TEST_F(PropertyHashIndexDoubleNaNTest, findsADoubleHoldingNaNByAnotherNaNPayload) {
    EXPECT_EQ(countMatches(-NAN_VALUE), 1);
}

TEST_F(PropertyHashIndexDoubleNaNTest, findsZeroByNegativeZero) {
    EXPECT_EQ(countMatches(-0.0), 1);
}
