#include <gtest/gtest.h>

#include <stddef.h>

#include <memory>
#include <string>
#include <vector>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/IR/OwningOpRef.h"
#include "mlir/IR/Verifier.h"
#include "mlir/Parser/Parser.h"
#include "mlir/Pass/PassManager.h"

#include "Graph.h"
#include "IRContext.h"
#include "JobSystem.h"
#include "metadata/LabelSet.h"
#include "reader/GraphReader.h"
#include "versioning/Change.h"
#include "versioning/CommitBuilder.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"
#include "writers/DataPartBuilder.h"
#include "writers/MetadataBuilder.h"

#include "CardinalityEstimation.h"

#include "DBDialect.h"
#include "DBOps.h"
#include "DBPasses.h"
#include "StorageDialect.h"

#include "IRTestOps.h"
#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

std::string literalList(size_t length) {
    std::string list = "[";
    for (size_t element = 1; element <= length; element++) {
        if (element > 1) {
            list += ", ";
        }

        list += std::to_string(element);
    }

    return list + "]";
}

// 600 rows reach the hop to the compartment on 200 reactions, so two rows in three repeat a
// reaction. The body reads the compartment's rank and compares each number of @param list with it.
std::string comprehensionProgram(const std::string& list) {
    return R"mlir(
func.func @main() {
  %list = db.constant()mlir" + list + R"mlir()
  %x = db.scan_nodes_by_label(["Entity"]) : !db.column<!storage.node_id>
  %r, %e0, %t0, %x1 = db.get_in_edges_by_type_and_label(%x, ["INPUT"], ["Reaction"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %r1, %e1, %t1, %c = db.get_out_edges_by_type_and_label(%r, ["IN"], ["Compartment"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %rank = db.get_node_properties(%c, "rank") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %compared = db.list_comprehension(%list, {%rank}) {
  ^bb0(%element: !db.column<none>, %tag: !db.column<ui64>, %rankIn: !db.column<!storage.nullable<i64>>):
    %equal = db.eq %element, %rankIn : (!db.column<none>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>
    db.comprehension_yield tag %tag, %equal : !db.column<!storage.bool>
  } : (!db.column<!storage.list<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.nullable<!storage.list<!storage.bool>>>
  db.output(%compared) names ["compared"] : !db.column<!storage.nullable<!storage.list<!storage.bool>>>
  return
}
)mlir";
}

// The same rows, whose body tests whether any number of @param list is above the rank
std::string predicateProgram(const std::string& list) {
    return R"mlir(
func.func @main() {
  %list = db.constant()mlir" + list + R"mlir()
  %x = db.scan_nodes_by_label(["Entity"]) : !db.column<!storage.node_id>
  %r, %e0, %t0, %x1 = db.get_in_edges_by_type_and_label(%x, ["INPUT"], ["Reaction"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %r1, %e1, %t1, %c = db.get_out_edges_by_type_and_label(%r, ["IN"], ["Compartment"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %rank = db.get_node_properties(%c, "rank") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %any = db.list_predicate(%list, {%rank}) kind any {
  ^bb0(%element: !db.column<none>, %tag: !db.column<ui64>, %rankIn: !db.column<!storage.nullable<i64>>):
    %above = db.gt %element, %rankIn : (!db.column<none>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>
    db.comprehension_yield tag %tag, %above : !db.column<!storage.bool>
  } : (!db.column<!storage.list<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>
  db.output(%any) names ["any"] : !db.column<!storage.bool>
  return
}
)mlir";
}

}

// form_dependent_factors weighs an op of a factor's body as the stage planner does: a body run
// per element of a list costs its ops times the list's length. The graph holds 4 Compartment,
// 200 Reaction and 600 Entity nodes: each reaction is IN one compartment and has 3 INPUT
// entities of its own.
class FactorRowCostTest : public TuringTest {
protected:
    void initialize() override {
        _jobSystem = std::make_unique<JobSystem>();
        _jobSystem->init();

        _mlirContext.getOrLoadDialect<mlir::func::FuncDialect>();
        _mlirContext.getOrLoadDialect<mlir::storage::Storage>();
        _mlirContext.getOrLoadDialect<mlir::db::DB>();

        buildGraph();
    }

    void terminate() override {
        _jobSystem->terminate();
    }

    void buildGraph() {
        _graph = Graph::create();

        auto change = _graph->newChange();
        auto* commitBuilder = change->access().getTip();
        auto& builder = commitBuilder->newBuilder();
        auto& metadata = builder.getMetadata();

        const LabelSet compartmentLabelSet = LabelSet::fromList({metadata.getOrCreateLabel("Compartment")});
        const LabelSet reactionLabelSet = LabelSet::fromList({metadata.getOrCreateLabel("Reaction")});
        const LabelSet entityLabelSet = LabelSet::fromList({metadata.getOrCreateLabel("Entity")});
        const EdgeTypeID inType = metadata.getOrCreateEdgeType("IN");
        const EdgeTypeID inputType = metadata.getOrCreateEdgeType("INPUT");

        std::vector<NodeID> compartments;
        for (size_t compartment = 0; compartment < COMPARTMENT_COUNT; compartment++) {
            compartments.push_back(builder.addNode(compartmentLabelSet));
        }

        for (size_t reaction = 0; reaction < REACTION_COUNT; reaction++) {
            const NodeID reactionNode = builder.addNode(reactionLabelSet);
            builder.addEdge(inType, reactionNode, compartments[reaction % COMPARTMENT_COUNT]);

            for (size_t input = 0; input < INPUTS_PER_REACTION; input++) {
                const NodeID entityNode = builder.addNode(entityLabelSet);
                builder.addEdge(inputType, reactionNode, entityNode);
            }
        }

        const auto submitResult = change->access().submit(*_jobSystem);
        ASSERT_TRUE(submitResult);
    }

    // The factors form_dependent_factors leaves in @param programText, counting on the graph
    size_t countFactorsFormed(const std::string& programText) {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        const CardinalityEstimation estimation(reader.getView());
        const mlir::db::DBPassContext passContext {._estimation = &estimation};

        mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(programText, mlir::ParserConfig(&_mlirContext));
        EXPECT_TRUE(module);
        if (!module) {
            return 0;
        }

        mlir::PassManager passManager(&_mlirContext);
        passManager.addPass(mlir::db::createFormDependentFactors(&passContext));
        EXPECT_TRUE(mlir::succeeded(passManager.run(*module)));
        EXPECT_TRUE(mlir::succeeded(mlir::verify(*module)));

        return countOps<mlir::db::DependentFactor>(*module);
    }

    static constexpr size_t COMPARTMENT_COUNT = 4;
    static constexpr size_t REACTION_COUNT = 200;
    static constexpr size_t INPUTS_PER_REACTION = 3;

    std::unique_ptr<JobSystem> _jobSystem;
    std::unique_ptr<Graph> _graph;
    IRContext _mlirContext;
};

// A property read and 100 comparisons per row: the body costs more than the lookup and the
// gather of its one column, counted once per element
TEST_F(FactorRowCostTest, formsAFactorWhoseBodyRunsOverEachElementOfALongList) {
    EXPECT_EQ(countFactorsFormed(comprehensionProgram(literalList(100))), 1u);
}

TEST_F(FactorRowCostTest, formsAFactorWhosePredicateRunsOverEachElementOfALongList) {
    EXPECT_EQ(countFactorsFormed(predicateProgram(literalList(100))), 1u);
}

// A property read and 2 comparisons per row save less than the lookup a row pays
TEST_F(FactorRowCostTest, formsNoFactorWhoseBodyRunsOverAShortList) {
    EXPECT_EQ(countFactorsFormed(comprehensionProgram(literalList(2))), 0u);
}

TEST_F(FactorRowCostTest, formsNoFactorWhosePredicateRunsOverAShortList) {
    EXPECT_EQ(countFactorsFormed(predicateProgram(literalList(2))), 0u);
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
