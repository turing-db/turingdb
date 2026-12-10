#include <gtest/gtest.h>

#include <memory>
#include <optional>
#include <vector>

#include "Graph.h"
#include "ID.h"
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

// On simpledb, KNOWS_WELL is Remy -> Adam, Adam -> Remy and Ghosts -> Remy, and the 15
// INTERESTED_IN edges leave Remy (3), Adam (2), Maxime (2), Luc (2), Martina (1), Cyrus (2),
// Doruk (1) and Suhas (2). Every degree product below is worked out from those counts.
class DegreeProductOverridesTest : public TuringTest {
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

    void readSchema(const GraphMetadata& metadata) {
        const LabelMap& labels = metadata.labels();
        const std::optional<LabelID> person = labels.get("Person");
        ASSERT_TRUE(person.has_value());
        const std::optional<LabelID> interest = labels.get("Interest");
        ASSERT_TRUE(interest.has_value());

        _person = LabelSet::fromList({person.value()});
        _interest = LabelSet::fromList({interest.value()});

        const EdgeTypeMap& edgeTypes = metadata.edgeTypes();
        const std::optional<EdgeTypeID> knowsWell = edgeTypes.get("KNOWS_WELL");
        ASSERT_TRUE(knowsWell.has_value());
        const std::optional<EdgeTypeID> interestedIn = edgeTypes.get("INTERESTED_IN");
        ASSERT_TRUE(interestedIn.has_value());

        _knowsWell = {knowsWell.value()};
        _interestedIn = {interestedIn.value()};
        _knowsWellThenInterestedIn = {knowsWell.value(), interestedIn.value()};
        _interestedInThenKnowsWell = {interestedIn.value(), knowsWell.value()};
    }

    static DegreeSelection select(const std::vector<EdgeTypeID>& edgeTypes, bool isOut) {
        return DegreeSelection {._edgeTypes = edgeTypes, ._isEveryType = false, ._isOut = isOut};
    }

    static DegreeSelection selectEveryType(bool isOut) {
        return DegreeSelection {._edgeTypes = {}, ._isEveryType = true, ._isOut = isOut};
    }

    std::unique_ptr<JobSystem> _jobSystem;
    std::unique_ptr<Graph> _graph;
    LabelSet _person;
    LabelSet _interest;
    std::vector<EdgeTypeID> _knowsWell;
    std::vector<EdgeTypeID> _interestedIn;
    std::vector<EdgeTypeID> _knowsWellThenInterestedIn;
    std::vector<EdgeTypeID> _interestedInThenKnowsWell;
};

// Persons' in-degree in KNOWS_WELL times out-degree in INTERESTED_IN: Remy 2 * 3, Adam 1 * 2.
TEST_F(DegreeProductOverridesTest, estimateReadsTheOverride) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphView view = transaction.viewGraph();
    readSchema(view.metadata());

    const DegreeSelection inKnowsWell = select(_knowsWell, false);
    const DegreeSelection outInterestedIn = select(_interestedIn, true);

    CardinalityOverrides overrides;
    overrides.setDegreeProducts(_person, inKnowsWell, outInterestedIn, 500);

    size_t found = 0;
    EXPECT_TRUE(overrides.findDegreeProducts(_person, inKnowsWell, outInterestedIn, found));
    EXPECT_EQ(found, 500);

    const CardinalityEstimation graphEstimation(view);
    const CardinalityEstimation estimation(view, overrides);

    EXPECT_EQ(estimation.estimateDegreeProducts(_person, inKnowsWell, outInterestedIn), 500);
    EXPECT_EQ(graphEstimation.estimateDegreeProducts(_person, inKnowsWell, outInterestedIn), 8);
}

// A sum of d1 * d2 over the nodes is the sum of d2 * d1, so one override answers both orders,
// as the graph's own sum does.
TEST_F(DegreeProductOverridesTest, overrideAnswersTheSwappedPair) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphView view = transaction.viewGraph();
    readSchema(view.metadata());

    const DegreeSelection inKnowsWell = select(_knowsWell, false);
    const DegreeSelection outInterestedIn = select(_interestedIn, true);

    CardinalityOverrides overrides;
    overrides.setDegreeProducts(_person, inKnowsWell, outInterestedIn, 500);

    const CardinalityEstimation graphEstimation(view);
    const CardinalityEstimation estimation(view, overrides);

    EXPECT_EQ(estimation.estimateDegreeProducts(_person, outInterestedIn, inKnowsWell), 500);
    EXPECT_EQ(graphEstimation.estimateDegreeProducts(_person, outInterestedIn, inKnowsWell), 8);
}

// A selection is a set of edge types: the planner may list them in any order. Persons'
// out-degree in both types times in-degree in KNOWS_WELL: Remy 4 * 2, Adam 3 * 1.
TEST_F(DegreeProductOverridesTest, overrideAnswersTheTypesInAnyOrder) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphView view = transaction.viewGraph();
    readSchema(view.metadata());

    const DegreeSelection inKnowsWell = select(_knowsWell, false);
    const DegreeSelection outBothInOneOrder = select(_knowsWellThenInterestedIn, true);
    const DegreeSelection outBothInTheOther = select(_interestedInThenKnowsWell, true);

    CardinalityOverrides overrides;
    overrides.setDegreeProducts(_person, outBothInOneOrder, inKnowsWell, 700);

    const CardinalityEstimation graphEstimation(view);
    const CardinalityEstimation estimation(view, overrides);

    EXPECT_EQ(estimation.estimateDegreeProducts(_person, outBothInOneOrder, inKnowsWell), 700);
    EXPECT_EQ(estimation.estimateDegreeProducts(_person, outBothInTheOther, inKnowsWell), 700);
    EXPECT_EQ(estimation.estimateDegreeProducts(_person, inKnowsWell, outBothInTheOther), 700);

    EXPECT_EQ(graphEstimation.estimateDegreeProducts(_person, outBothInOneOrder, inKnowsWell), 11);
    EXPECT_EQ(graphEstimation.estimateDegreeProducts(_person, outBothInTheOther, inKnowsWell), 11);
}

// The override owns its edge types: the span it was set from may die before the lookup.
TEST_F(DegreeProductOverridesTest, overrideOutlivesTheTypesItWasSetFrom) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphView view = transaction.viewGraph();
    readSchema(view.metadata());

    CardinalityOverrides overrides;
    {
        const std::vector<EdgeTypeID> knowsWell = _knowsWell;
        const std::vector<EdgeTypeID> interestedIn = _interestedIn;
        overrides.setDegreeProducts(_person, select(knowsWell, false), select(interestedIn, true), 500);
    }

    const CardinalityEstimation estimation(view, overrides);

    EXPECT_EQ(estimation.estimateDegreeProducts(_person, select(_knowsWell, false), select(_interestedIn, true)), 500);
}

// Each of these differs from the overridden triple in one part, so each reads the graph.
TEST_F(DegreeProductOverridesTest, otherTriplesReadTheGraph) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphView view = transaction.viewGraph();
    readSchema(view.metadata());

    const DegreeSelection inKnowsWell = select(_knowsWell, false);
    const DegreeSelection outKnowsWell = select(_knowsWell, true);
    const DegreeSelection outInterestedIn = select(_interestedIn, true);
    const DegreeSelection inInterestedIn = select(_interestedIn, false);
    const DegreeSelection outEveryType = selectEveryType(true);

    CardinalityOverrides overrides;
    overrides.setDegreeProducts(_person, inKnowsWell, outInterestedIn, 500);

    const CardinalityEstimation estimation(view, overrides);

    // Remy 1 * 3, Adam 1 * 2
    EXPECT_EQ(estimation.estimateDegreeProducts(_person, outKnowsWell, outInterestedIn), 5);

    // Remy 2 * 4, Adam 1 * 3
    EXPECT_EQ(estimation.estimateDegreeProducts(_person, inKnowsWell, outEveryType), 11);

    // No person is the target of an INTERESTED_IN edge
    EXPECT_EQ(estimation.estimateDegreeProducts(_person, inKnowsWell, inInterestedIn), 0);

    // Ghosts 1 * 1
    EXPECT_EQ(estimation.estimateDegreeProducts(_interest, outKnowsWell, inInterestedIn), 1);
}

// Twice the same selection pairs a node's edges with each other, never with themselves: the
// sum is of degree * (degree - 1), and an override of it means that same quantity.
// Persons' out-degree in INTERESTED_IN: 3 * 2 + 5 * (2 * 1) + 2 * (1 * 0) = 16.
TEST_F(DegreeProductOverridesTest, overrideOfOneSelectionTwiceIsReadAsIs) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphView view = transaction.viewGraph();
    readSchema(view.metadata());

    const DegreeSelection outInterestedIn = select(_interestedIn, true);

    CardinalityOverrides overrides;
    overrides.setDegreeProducts(_person, outInterestedIn, outInterestedIn, 40);

    const CardinalityEstimation graphEstimation(view);
    const CardinalityEstimation estimation(view, overrides);

    EXPECT_EQ(graphEstimation.estimateDegreeProducts(_person, outInterestedIn, outInterestedIn), 16);
    EXPECT_EQ(estimation.estimateDegreeProducts(_person, outInterestedIn, outInterestedIn), 40);
}

TEST_F(DegreeProductOverridesTest, findReportsATripleWithNoOverride) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphView view = transaction.viewGraph();
    readSchema(view.metadata());

    const DegreeSelection inKnowsWell = select(_knowsWell, false);
    const DegreeSelection outInterestedIn = select(_interestedIn, true);

    CardinalityOverrides overrides;
    overrides.setNodeCount(_person, 1000);

    size_t found = 0;
    EXPECT_FALSE(overrides.findDegreeProducts(_person, inKnowsWell, outInterestedIn, found));
}

// The planner names each edge type of a selection once, so a type listed twice in an override
// still names the same selection.
TEST_F(DegreeProductOverridesTest, overrideReadsATypeListedTwiceAsOnce) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphView view = transaction.viewGraph();
    readSchema(view.metadata());

    const std::vector<EdgeTypeID> knowsWellTwice = {_knowsWell.front(), _knowsWell.front()};

    CardinalityOverrides overrides;
    overrides.setDegreeProducts(_person, select(knowsWellTwice, false), select(_interestedIn, true), 500);

    const CardinalityEstimation estimation(view, overrides);

    EXPECT_EQ(estimation.estimateDegreeProducts(_person, select(_knowsWell, false), select(_interestedIn, true)), 500);
}
