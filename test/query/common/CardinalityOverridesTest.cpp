#include <gtest/gtest.h>

#include <stddef.h>

#include <array>
#include <memory>
#include <optional>
#include <string_view>
#include <type_traits>

#include "Graph.h"
#include "JobSystem.h"
#include "SimpleGraph.h"
#include "datapart/DegreeProducts.h"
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
    overrides.setOutEdgeCount(founder, 9000);
    overrides.setInEdgeCount(bioinformatics, 10000);

    const CardinalityEstimation graphEstimation(view);
    const CardinalityEstimation estimation(view, overrides);

    EXPECT_EQ(estimation.estimateNodeCount(everyNode), 5000);
    EXPECT_EQ(estimation.estimateNodeCount(person), 1000000);
    EXPECT_EQ(estimation.estimateEdgeCount(), 6000);
    EXPECT_EQ(estimation.estimateEdgeCount(person, interest), 7000);
    EXPECT_EQ(estimation.estimateEdgeCount(person, knowsWell.value(), person), 8000);
    EXPECT_EQ(estimation.estimateOutEdgeCount(founder), 9000);
    EXPECT_EQ(estimation.estimateInEdgeCount(bioinformatics), 10000);

    EXPECT_EQ(graphEstimation.estimateNodeCount(everyNode), 18);
    EXPECT_EQ(graphEstimation.estimateNodeCount(person), 8);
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

// The out-edge index of a label set holds the edges a tombstone deleted too, so the edges its
// scan walks and the live edges from that label set are two counts, each with its own key
TEST_F(CardinalityOverridesTest, indexWalksAndLiveEdgesHaveTheirOwnKeys) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphView view = transaction.viewGraph();
    const GraphMetadata& metadata = view.metadata();

    LabelSet founder;
    ASSERT_TRUE(getLabelSet(metadata, "Founder", founder));
    LabelSet bioinformatics;
    ASSERT_TRUE(getLabelSet(metadata, "Bioinformatics", bioinformatics));
    const LabelSet everyNode;

    CardinalityOverrides overrides;
    overrides.setEdgeCount({founder, std::nullopt, everyNode}, 7);
    overrides.setEdgeCount({everyNode, std::nullopt, bioinformatics}, 8);
    overrides.setEdgeCount({everyNode, std::nullopt, everyNode}, 9);

    const CardinalityEstimation graphEstimation(view);
    const CardinalityEstimation estimation(view, overrides);

    EXPECT_EQ(estimation.estimateEdgeCount(founder, everyNode), 7);
    EXPECT_EQ(estimation.estimateEdgeCount(everyNode, bioinformatics), 8);
    EXPECT_EQ(estimation.estimateEdgeCount(), 9);
    EXPECT_EQ(estimation.estimateOutEdgeCount(founder), graphEstimation.estimateOutEdgeCount(founder));
    EXPECT_EQ(estimation.estimateInEdgeCount(bioinformatics), graphEstimation.estimateInEdgeCount(bioinformatics));
    EXPECT_EQ(estimation.estimateOutEdgeCount(everyNode), graphEstimation.estimateOutEdgeCount(everyNode));

    overrides.setOutEdgeCount(founder, 9000);
    overrides.setInEdgeCount(bioinformatics, 10000);

    EXPECT_EQ(estimation.estimateOutEdgeCount(founder), 9000);
    EXPECT_EQ(estimation.estimateInEdgeCount(bioinformatics), 10000);
    EXPECT_EQ(estimation.estimateEdgeCount(founder, everyNode), 7);
    EXPECT_EQ(estimation.estimateEdgeCount(everyNode, bioinformatics), 8);
}

// The degree lift divides the degree products by the edge counts, so a planner given overrides
// reads both from them. A product is the same sum whichever selection comes first.
TEST_F(CardinalityOverridesTest, degreeProductsReadTheOverrides) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphView view = transaction.viewGraph();
    const GraphMetadata& metadata = view.metadata();

    LabelSet person;
    ASSERT_TRUE(getLabelSet(metadata, "Person", person));

    const EdgeTypeMap& edgeTypes = metadata.edgeTypes();
    const std::optional<EdgeTypeID> knowsWell = edgeTypes.get("KNOWS_WELL");
    const std::optional<EdgeTypeID> interestedIn = edgeTypes.get("INTERESTED_IN");
    ASSERT_TRUE(knowsWell.has_value());
    ASSERT_TRUE(interestedIn.has_value());

    const std::array<EdgeTypeID, 2> bothTypes {knowsWell.value(), interestedIn.value()};
    const std::array<EdgeTypeID, 2> bothTypesReversed {interestedIn.value(), knowsWell.value()};
    const DegreeSelection outBoth {._edgeTypes = bothTypes, ._isOut = true};
    const DegreeSelection outBothReversed {._edgeTypes = bothTypesReversed, ._isOut = true};
    const DegreeSelection inEveryType {._isEveryType = true, ._isOut = false};

    CardinalityOverrides overrides;
    overrides.setDegreeProducts(person, outBoth, inEveryType, 4000);

    const CardinalityEstimation graphEstimation(view);
    const CardinalityEstimation estimation(view, overrides);

    EXPECT_EQ(estimation.estimateDegreeProducts(person, outBoth, inEveryType), 4000);
    EXPECT_EQ(estimation.estimateDegreeProducts(person, inEveryType, outBothReversed), 4000);
    EXPECT_EQ(estimation.estimateDegreeProducts(person, outBoth, outBoth),
              graphEstimation.estimateDegreeProducts(person, outBoth, outBoth));
}

TEST_F(CardinalityOverridesTest, temporaryOverridesDoNotBind) {
    static_assert(std::is_constructible_v<CardinalityEstimation, GraphView, const CardinalityOverrides&>);
    static_assert(!std::is_constructible_v<CardinalityEstimation, GraphView, CardinalityOverrides>);
}
