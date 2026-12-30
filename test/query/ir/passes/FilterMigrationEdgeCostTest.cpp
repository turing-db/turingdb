#include <gtest/gtest.h>

#include <memory>
#include <string>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/IR/OwningOpRef.h"
#include "mlir/IR/Verifier.h"
#include "mlir/Parser/Parser.h"
#include "mlir/Pass/PassManager.h"
#include "llvm/Support/raw_ostream.h"

#include "Graph.h"
#include "IRContext.h"
#include "JobSystem.h"
#include "SimpleGraph.h"
#include "reader/GraphReader.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"

#include "CardinalityEstimation.h"

#include "DBCostModelSettings.h"
#include "DBDialect.h"
#include "DBOps.h"
#include "DBPasses.h"
#include "StorageDialect.h"

#include "IRTestOps.h"
#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

// MATCH (p:Person)-[:KNOWS_WELL]->(q) WHERE p.age <> 40 RETURN q: the conjunct keeps 7 Persons in
// 8, and the hop reads the 2.1 edges of a Person to keep 0.25 of them
const char* const sparseHopProgram = R"mlir(
func.func @main() {
  %p = db.scan_nodes_by_label(["Person"]) : !db.column<!storage.node_id>
  %age = db.get_node_properties(%p, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %forty = db.constant(40 : i64)
  %other = db.neq %age, %forty : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  %kept = db.filter(%other, {%p}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>
  %p1, %e, %t, %q = db.get_out_edges_by_type(%kept, ["KNOWS_WELL"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  db.output(%q) names ["q"] : !db.column<!storage.node_id>
  return
}
)mlir";

// MATCH (p:Person)-[:KNOWS_WELL]->(q:Person) WHERE p.age <> 40 RETURN q: of the 2.1 edges of a
// Person the hop reads, it tests the labels at the far end of the 0.25 that are KNOWS_WELL
const char* const labelledHopProgram = R"mlir(
func.func @main() {
  %p = db.scan_nodes_by_label(["Person"]) : !db.column<!storage.node_id>
  %age = db.get_node_properties(%p, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %forty = db.constant(40 : i64)
  %other = db.neq %age, %forty : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  %kept = db.filter(%other, {%p}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>
  %p1, %e, %t, %q = db.get_out_edges_by_type_and_label(%kept, ["KNOWS_WELL"], ["Person"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  db.output(%q) names ["q"] : !db.column<!storage.node_id>
  return
}
)mlir";

}

// migrate_filter_conjuncts prices each edge a hop reads at skipped_edge_cost, and each edge whose
// far end it tests the labels of at label_tested_edge_cost
class FilterMigrationEdgeCostTest : public TuringTest {
protected:
    void initialize() override {
        _jobSystem = std::make_unique<JobSystem>();
        _jobSystem->init();

        _graph = Graph::create();
        SimpleGraph::createSimpleGraph(_graph.get());

        _mlirContext.getOrLoadDialect<mlir::func::FuncDialect>();
        _mlirContext.getOrLoadDialect<mlir::storage::Storage>();
        _mlirContext.getOrLoadDialect<mlir::db::DB>();
    }

    void terminate() override {
        _jobSystem->terminate();
    }

    // Whether migrate_filter_conjuncts moves the comparison of @param programText past the hop
    template <typename HopOp>
    bool movesPastTheHop(const char* programText, const mlir::db::CostModelSettings& costModel) {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        const CardinalityEstimation estimation(reader.getView());
        const mlir::db::DBPassContext passContext {._estimation = &estimation, ._settings = {._costModel = costModel}};

        mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(programText, mlir::ParserConfig(&_mlirContext));
        EXPECT_TRUE(module);
        if (!module) {
            return false;
        }

        mlir::PassManager passManager(&_mlirContext);
        passManager.addPass(mlir::db::createMigrateFilterConjuncts(&passContext));
        EXPECT_TRUE(mlir::succeeded(passManager.run(*module)));
        EXPECT_TRUE(mlir::succeeded(mlir::verify(*module))) << print(*module);

        mlir::db::NeqOp comparison = collect<mlir::db::NeqOp>(*module).front();
        HopOp hop = collect<HopOp>(*module).front();
        return hop->isBeforeInBlock(comparison);
    }

    static std::string print(mlir::ModuleOp module) {
        std::string text;
        llvm::raw_string_ostream stream(text);
        module.print(stream);
        return text;
    }

    std::unique_ptr<JobSystem> _jobSystem;
    std::unique_ptr<Graph> _graph;
    IRContext _mlirContext;
};

TEST_F(FilterMigrationEdgeCostTest, testsAfterASparseHopWhoseEdgesAreCheap) {
    const mlir::db::CostModelSettings costModel;
    EXPECT_TRUE(movesPastTheHop<mlir::db::GetOutEdgesByType>(sparseHopProgram, costModel));
}

// At 1000 an edge read, the hop costs more per row it removes than the comparison does
TEST_F(FilterMigrationEdgeCostTest, testsBeforeASparseHopWhoseEdgesAreDear) {
    mlir::db::CostModelSettings costModel;
    costModel._skippedEdgeCost = 1000;

    EXPECT_FALSE(movesPastTheHop<mlir::db::GetOutEdgesByType>(sparseHopProgram, costModel));
}

TEST_F(FilterMigrationEdgeCostTest, testsAfterALabelledHopWhoseLabelTestsAreCheap) {
    const mlir::db::CostModelSettings costModel;
    EXPECT_TRUE(movesPastTheHop<mlir::db::GetOutEdgesByTypeAndLabel>(labelledHopProgram, costModel));
}

// At 1000 a label test, the hop costs more per row it removes than the comparison does, though
// its edges of other types stay at a skipped edge's cost
TEST_F(FilterMigrationEdgeCostTest, testsBeforeALabelledHopWhoseLabelTestsAreDear) {
    mlir::db::CostModelSettings costModel;
    costModel._labelTestedEdgeCost = 1000;

    EXPECT_FALSE(movesPastTheHop<mlir::db::GetOutEdgesByTypeAndLabel>(labelledHopProgram, costModel));
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
