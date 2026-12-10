#include <gtest/gtest.h>

#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"

#include "Graph.h"
#include "ID.h"
#include "IRContext.h"
#include "SimpleGraph.h"
#include "datapart/DegreeProducts.h"
#include "metadata/GraphMetadata.h"
#include "metadata/LabelSet.h"
#include "reader/GraphReader.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"

#include "CardinalityEstimation.h"
#include "CardinalityOverrides.h"
#include "CypherAnalyzer.h"
#include "CypherAST.h"
#include "CypherParser.h"
#include "PlannerObserver.h"

#include "DBDialect.h"
#include "DBPassPipeline.h"
#include "DBPasses.h"
#include "DBProgramGenerator.h"
#include "NLDialect.h"
#include "StorageDialect.h"

#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

// The walk reaches p over a KNOWS_WELL edge it is the target of, then leaves it over an
// INTERESTED_IN edge, so its fan-out at p reads the persons' in-degree in KNOWS_WELL times
// their out-degree in INTERESTED_IN: Remy 2 * 3 + Adam 1 * 2 = 8, over every node as over
// the persons.
constexpr std::string_view TWO_HOP_QUERY = "MATCH (a)-[:KNOWS_WELL]->(p:Person)-[:INTERESTED_IN]->(i:Interest) RETURN i";

constexpr size_t GRAPH_DEGREE_PRODUCTS = 8;
constexpr size_t SKEWED_DEGREE_PRODUCTS = 10000;

class RerootEstimateObserver : public PlannerObserver {
public:
    void onRemark(const PlannerPass& pass, const PlannerRemark& remark) override {
        if (pass._name != "reroot_pattern_at_cheapest_node") {
            return;
        }

        for (const PlannerRemarkArg& arg : remark._args) {
            if (arg._key == "Estimate") {
                _estimates += remark._name;
                _estimates += ": ";
                _estimates += arg._value;
                _estimates += "\n";
            }
        }
    }

    const std::string& getEstimates() const { return _estimates; }

private:
    std::string _estimates;
};

}

// The reroot pass weighs every start of the walk by the rows each hop makes, so the text of
// its estimates changes with the fan-out the planner works out at p.
class DegreeProductOverrideEstimateTest : public TuringTest {
protected:
    void initialize() override {
        _graph = Graph::create();
        SimpleGraph::createSimpleGraph(_graph.get());

        _mlirContext.getOrLoadDialect<mlir::func::FuncDialect>();
        _mlirContext.getOrLoadDialect<mlir::storage::Storage>();
        _mlirContext.getOrLoadDialect<mlir::db::DB>();
        _mlirContext.getOrLoadDialect<mlir::nl::NL>();

        _passPipeline = std::make_unique<DBPassPipeline>(&_mlirContext);

        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphMetadata& metadata = transaction.viewGraph().metadata();

        const std::optional<LabelID> person = metadata.labels().get("Person");
        ASSERT_TRUE(person.has_value());
        _person = LabelSet::fromList({person.value()});

        const EdgeTypeMap& edgeTypes = metadata.edgeTypes();
        const std::optional<EdgeTypeID> knowsWell = edgeTypes.get("KNOWS_WELL");
        ASSERT_TRUE(knowsWell.has_value());
        const std::optional<EdgeTypeID> interestedIn = edgeTypes.get("INTERESTED_IN");
        ASSERT_TRUE(interestedIn.has_value());

        _knowsWell = {knowsWell.value()};
        _interestedIn = {interestedIn.value()};
    }

    // The overrides go on the persons and on every node, so they apply whichever labels the
    // walk knows on p.
    void setDegreeProducts(CardinalityOverrides& overrides, size_t sum) {
        const DegreeSelection inKnowsWell {._edgeTypes = _knowsWell, ._isEveryType = false, ._isOut = false};
        const DegreeSelection outInterestedIn {._edgeTypes = _interestedIn, ._isEveryType = false, ._isOut = true};

        overrides.setDegreeProducts(_person, inKnowsWell, outInterestedIn, sum);
        overrides.setDegreeProducts(LabelSet {}, inKnowsWell, outInterestedIn, sum);
    }

    // The graph's own node counts: 8 persons, 18 nodes
    void setGraphNodeCounts(CardinalityOverrides& overrides) {
        overrides.setNodeCount(_person, 8);
        overrides.setNodeCount(LabelSet {}, 18);
    }

    // The graph's own count of KNOWS_WELL edges between persons: Remy -> Adam, Adam -> Remy
    void setGraphPersonEdgeCount(CardinalityOverrides& overrides) {
        overrides.setEdgeCount({._source = _person, ._edgeType = _knowsWell.front(), ._target = _person}, 2);
    }

    // The graph's own sum of every pair of the persons' degrees in KNOWS_WELL, in INTERESTED_IN
    // and in every type, on either side, so any lift at p can read an override
    void setGraphPersonDegreeProducts(CardinalityOverrides& overrides) {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphView view = transaction.viewGraph();
        const CardinalityEstimation graphEstimation(view);

        std::vector<DegreeSelection> selections;
        for (const bool isOut : {true, false}) {
            selections.push_back({._edgeTypes = _knowsWell, ._isEveryType = false, ._isOut = isOut});
            selections.push_back({._edgeTypes = _interestedIn, ._isEveryType = false, ._isOut = isOut});
            selections.push_back({._edgeTypes = {}, ._isEveryType = true, ._isOut = isOut});
        }

        for (size_t first = 0; first < selections.size(); first++) {
            for (size_t second = first; second < selections.size(); second++) {
                const size_t sum = graphEstimation.estimateDegreeProducts(_person, selections[first], selections[second]);
                overrides.setDegreeProducts(_person, selections[first], selections[second], sum);
            }
        }
    }

    void estimate(const CardinalityOverrides* overrides, std::string& estimates) {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        const GraphView view = reader.getView();

        const CardinalityOverrides noOverrides;
        const CardinalityEstimation estimation(view, overrides ? *overrides : noOverrides);

        CypherAST ast(nullptr, TWO_HOP_QUERY);
        CypherParser parser(&ast);
        parser.parse(TWO_HOP_QUERY);

        CypherAnalyzer analyzer(&ast, view);
        analyzer.analyze();

        mlir::OpBuilder builder(&_mlirContext);
        mlir::OwningOpRef<mlir::ModuleOp> owningModule = mlir::ModuleOp::create(builder.getUnknownLoc());
        mlir::ModuleOp module = owningModule.get();

        RerootEstimateObserver observer;
        const mlir::db::DBPassContext passContext {._estimation = &estimation, ._observer = &observer};
        DBProgramGenerator generator(&module, nullptr, passContext);
        generator.setPassPipeline(_passPipeline.get());
        generator.generate(&ast);

        estimates = observer.getEstimates();
    }

    IRContext _mlirContext;
    std::unique_ptr<DBPassPipeline> _passPipeline;
    std::unique_ptr<Graph> _graph;
    LabelSet _person;
    std::vector<EdgeTypeID> _knowsWell;
    std::vector<EdgeTypeID> _interestedIn;
};

TEST_F(DegreeProductOverrideEstimateTest, skewedDegreeProductsChangeTheFanOut) {
    std::string graphEstimates;
    estimate(nullptr, graphEstimates);
    ASSERT_FALSE(graphEstimates.empty());

    CardinalityOverrides overrides;
    setDegreeProducts(overrides, SKEWED_DEGREE_PRODUCTS);

    std::string skewedEstimates;
    estimate(&overrides, skewedEstimates);

    EXPECT_NE(graphEstimates.find("KeptRoot: started at Person"), std::string::npos);
    EXPECT_NE(skewedEstimates.find("KeptRoot: started at Interest"), std::string::npos);
}

// An override equal to the graph's sum describes the same graph, so the planner estimates as
// it does with no override. A degree-product override alone names no count of the persons, so
// the lifts it does not cover still read the graph's products.
TEST_F(DegreeProductOverrideEstimateTest, degreeProductsEqualToTheGraphsChangeNothing) {
    std::string graphEstimates;
    estimate(nullptr, graphEstimates);
    ASSERT_FALSE(graphEstimates.empty());

    CardinalityOverrides overrides;
    setDegreeProducts(overrides, GRAPH_DEGREE_PRODUCTS);

    std::string overriddenEstimates;
    estimate(&overrides, overriddenEstimates);

    EXPECT_EQ(overriddenEstimates, graphEstimates);
}

// The lift at p is (8 / 3) / (15 / 8), not 1: a node count override with no degree-product
// override falls back to uniform degrees, so it changes the estimate even though its counts
// are the graph's.
TEST_F(DegreeProductOverrideEstimateTest, nodeCountOverrideWithoutDegreeProductsAssumesUniformDegrees) {
    std::string graphEstimates;
    estimate(nullptr, graphEstimates);
    ASSERT_FALSE(graphEstimates.empty());

    CardinalityOverrides overrides;
    setGraphNodeCounts(overrides);

    std::string uniformEstimates;
    estimate(&overrides, uniformEstimates);

    EXPECT_NE(uniformEstimates, graphEstimates);
}

// Over an overridden label set, a degree-product override for the exact triple still sets
// the lift, so two sums give two estimates. Without it both would assume uniform degrees.
TEST_F(DegreeProductOverrideEstimateTest, degreeProductOverrideSetsTheLiftOverAnOverriddenLabelSet) {
    CardinalityOverrides graphOverrides;
    setGraphNodeCounts(graphOverrides);
    setDegreeProducts(graphOverrides, GRAPH_DEGREE_PRODUCTS);

    CardinalityOverrides skewedOverrides;
    setGraphNodeCounts(skewedOverrides);
    setDegreeProducts(skewedOverrides, SKEWED_DEGREE_PRODUCTS);

    std::string graphEstimates;
    estimate(&graphOverrides, graphEstimates);
    ASSERT_FALSE(graphEstimates.empty());

    std::string skewedEstimates;
    estimate(&skewedOverrides, skewedEstimates);

    EXPECT_NE(skewedEstimates, graphEstimates);
}

// An edge-count override names the persons, so with no degree-product
// override the lift at p falls back to uniform degrees, even at the graph's own count.
TEST_F(DegreeProductOverrideEstimateTest, edgeCountOverrideWithoutDegreeProductsAssumesUniformDegrees) {
    std::string graphEstimates;
    estimate(nullptr, graphEstimates);
    ASSERT_FALSE(graphEstimates.empty());

    CardinalityOverrides overrides;
    setGraphPersonEdgeCount(overrides);

    std::string uniformEstimates;
    estimate(&overrides, uniformEstimates);

    EXPECT_NE(uniformEstimates, graphEstimates);
}

// With the edge count and every degree product of the persons set to the graph's, the
// overrides describe the graph, so the lifts read them and the estimates are the graph's.
TEST_F(DegreeProductOverrideEstimateTest, edgeCountAndDegreeProductOverridesUseTheLift) {
    std::string graphEstimates;
    estimate(nullptr, graphEstimates);
    ASSERT_FALSE(graphEstimates.empty());

    CardinalityOverrides overrides;
    setGraphPersonEdgeCount(overrides);
    setGraphPersonDegreeProducts(overrides);

    std::string overriddenEstimates;
    estimate(&overrides, overriddenEstimates);

    EXPECT_EQ(overriddenEstimates, graphEstimates);
}

// A degree-product override sets only the lift of its own triple: one the walk never reads
// leaves the node-overridden persons on uniform degrees.
TEST_F(DegreeProductOverrideEstimateTest, degreeProductOverrideOfAnotherTripleLeavesTheLift) {
    CardinalityOverrides nodeOverrides;
    setGraphNodeCounts(nodeOverrides);

    CardinalityOverrides otherTripleOverrides;
    setGraphNodeCounts(otherTripleOverrides);

    const DegreeSelection outKnowsWell {._edgeTypes = _knowsWell, ._isEveryType = false, ._isOut = true};
    const DegreeSelection outInterestedIn {._edgeTypes = _interestedIn, ._isEveryType = false, ._isOut = true};
    otherTripleOverrides.setDegreeProducts(_person, outKnowsWell, outInterestedIn, SKEWED_DEGREE_PRODUCTS);
    otherTripleOverrides.setDegreeProducts(LabelSet {}, outKnowsWell, outInterestedIn, SKEWED_DEGREE_PRODUCTS);

    std::string nodeEstimates;
    estimate(&nodeOverrides, nodeEstimates);
    ASSERT_FALSE(nodeEstimates.empty());

    std::string otherTripleEstimates;
    estimate(&otherTripleOverrides, otherTripleEstimates);

    EXPECT_EQ(otherTripleEstimates, nodeEstimates);
}
