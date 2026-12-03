#include <gtest/gtest.h>

#include <stddef.h>

#include <memory>
#include <optional>
#include <string_view>
#include <type_traits>

#include "Graph.h"
#include "JobSystem.h"
#include "SimpleGraph.h"
#include "metadata/GraphMetadata.h"
#include "metadata/LabelSet.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"

#include "CardinalityEstimation.h"
#include "CardinalityOverrides.h"

#include "TuringTest.h"

using namespace db;
using namespace turing::test;

class CardinalityOverridesTest : public TuringTest {
protected:
    void initialize() override {
        _jobSystem = std::make_unique<JobSystem>();
        _jobSystem->init();

        _graph = Graph::create();
        SimpleGraph::createSimpleGraph(_graph.get());
    }

    void terminate() override {
        _jobSystem->terminate();
    }

    bool getLabelSet(const GraphMetadata& metadata, std::string_view labelName, LabelSet& labelSet) {
        const LabelMap& labels = metadata.labels();
        const std::optional<LabelID> label = labels.get(labelName);
        if (!label.has_value()) {
            return false;
        }

        labelSet = LabelSet::fromList({label.value()});
        return true;
    }

    std::unique_ptr<JobSystem> _jobSystem;
    std::unique_ptr<Graph> _graph;
};

// Each key carries its own count, so a public method reading another key, or reading the
// graph past the overrides, answers a count this test does not expect.
TEST_F(CardinalityOverridesTest, everyEstimateReadsTheOverrides) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphView view = transaction.viewGraph();
    const GraphMetadata& metadata = view.metadata();

    LabelSet person;
    ASSERT_TRUE(getLabelSet(metadata, "Person", person));
    LabelSet interest;
    ASSERT_TRUE(getLabelSet(metadata, "Interest", interest));
    LabelSet founder;
    ASSERT_TRUE(getLabelSet(metadata, "Founder", founder));
    LabelSet bioinformatics;
    ASSERT_TRUE(getLabelSet(metadata, "Bioinformatics", bioinformatics));
    const LabelSet everyNode;

    const EdgeTypeMap& edgeTypes = metadata.edgeTypes();
    const std::optional<EdgeTypeID> knowsWell = edgeTypes.get("KNOWS_WELL");
    ASSERT_TRUE(knowsWell.has_value());

    CardinalityOverrides overrides;
    overrides.setNodeCount(everyNode, 5000);
    overrides.setNodeCount(person, 1000000);
    overrides.setEdgeCount({everyNode, std::nullopt, everyNode}, 6000);
    overrides.setEdgeCount({person, std::nullopt, interest}, 7000);
    overrides.setEdgeCount({person, knowsWell.value(), person}, 8000);
    overrides.setEdgeCount({founder, std::nullopt, everyNode}, 9000);
    overrides.setEdgeCount({everyNode, std::nullopt, bioinformatics}, 10000);

    const CardinalityEstimation graphEstimation(view);
    const CardinalityEstimation estimation(view, overrides);

    EXPECT_EQ(estimation.estimateNodeCount(everyNode), 5000);
    EXPECT_EQ(estimation.estimateNodeCount(person), 1000000);
    EXPECT_EQ(estimation.estimateEdgeCount(), 6000);
    EXPECT_EQ(estimation.estimateEdgeCount(person, interest), 7000);
    EXPECT_EQ(estimation.estimateEdgeCount(person, knowsWell.value(), person), 8000);
    EXPECT_EQ(estimation.estimateOutEdgeCount(founder), 9000);
    EXPECT_EQ(estimation.estimateInEdgeCount(bioinformatics), 10000);
    EXPECT_FALSE(estimation.shouldPreferCartesian(person, person, std::nullopt));

    EXPECT_EQ(graphEstimation.estimateNodeCount(everyNode), 18);
    EXPECT_EQ(graphEstimation.estimateNodeCount(person), 8);
    EXPECT_TRUE(graphEstimation.shouldPreferCartesian(person, person, std::nullopt));
}

TEST_F(CardinalityOverridesTest, keysWithoutOverrideReadTheGraph) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphView view = transaction.viewGraph();
    const GraphMetadata& metadata = view.metadata();

    LabelSet person;
    ASSERT_TRUE(getLabelSet(metadata, "Person", person));
    LabelSet interest;
    ASSERT_TRUE(getLabelSet(metadata, "Interest", interest));
    LabelSet founder;
    ASSERT_TRUE(getLabelSet(metadata, "Founder", founder));

    const EdgeTypeMap& edgeTypes = metadata.edgeTypes();
    const std::optional<EdgeTypeID> knowsWell = edgeTypes.get("KNOWS_WELL");
    ASSERT_TRUE(knowsWell.has_value());

    CardinalityOverrides overrides;
    overrides.setNodeCount(founder, 1000);
    overrides.setEdgeCount({person, std::nullopt, person}, 2000);

    const CardinalityEstimation graphEstimation(view);
    const CardinalityEstimation estimation(view, overrides);

    EXPECT_EQ(estimation.estimateNodeCount(person), graphEstimation.estimateNodeCount(person));
    EXPECT_EQ(estimation.estimateEdgeCount(), graphEstimation.estimateEdgeCount());
    EXPECT_EQ(estimation.estimateEdgeCount(person, interest), graphEstimation.estimateEdgeCount(person, interest));
    EXPECT_EQ(estimation.estimateEdgeCount(person, knowsWell.value(), person),
              graphEstimation.estimateEdgeCount(person, knowsWell.value(), person));
    EXPECT_EQ(estimation.estimateOutEdgeCount(person), graphEstimation.estimateOutEdgeCount(person));
    EXPECT_EQ(estimation.estimateInEdgeCount(person), graphEstimation.estimateInEdgeCount(person));
}

TEST_F(CardinalityOverridesTest, temporaryOverridesDoNotBind) {
    static_assert(std::is_constructible_v<CardinalityEstimation, GraphView, const CardinalityOverrides&>);
    static_assert(!std::is_constructible_v<CardinalityEstimation, GraphView, CardinalityOverrides>);
}
