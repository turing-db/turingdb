#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <string_view>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/Parser/Parser.h"

#include "Graph.h"
#include "SimpleGraph.h"
#include "reader/GraphReader.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"

#include "CardinalityEstimation.h"
#include "DBCostModelSettings.h"
#include "DBDialect.h"
#include "DBOps.h"
#include "DBRowEstimator.h"
#include "IRContext.h"
#include "StorageDialect.h"

#include "IRTestOps.h"
#include "TuringTest.h"

using namespace db;
using namespace turing::test;

// simpledb has 8 Person nodes. Only Remy, Adam, Maxime and Luc hold a dob, each a different one,
// so a test of a dob is null on the other 4
class NullAwarePredicateSelectivityTest : public TuringTest {
protected:
    void initialize() override {
        _graph = Graph::create();
        SimpleGraph::createSimpleGraph(_graph.get());

        _context.getOrLoadDialect<mlir::func::FuncDialect>();
        _context.getOrLoadDialect<mlir::storage::Storage>();
        _context.getOrLoadDialect<mlir::db::DB>();
    }

    // The share of rows of a Person scan %a the predicate @param body leaves in %kept keeps
    double estimateShare(std::string_view body) {
        const std::string program = R"mlir(
func.func @main() {
  %a = db.scan_nodes_by_label(["Person"]) : !db.column<!storage.node_id>
  %adob = db.get_node_properties(%a, "dob") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  %remy = db.constant("18/01" : !storage.string)
  %adam = db.constant("18/08" : !storage.string)
)mlir" + std::string(body) + R"mlir(
  db.output(%kept) : !db.column<!storage.bool>
  return
}
)mlir";

        const mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(program,
                                                                                                mlir::ParserConfig(&_context));
        EXPECT_TRUE(module);
        if (!module) {
            return -1;
        }

        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        const GraphView view = reader.getView();

        const CardinalityEstimation estimation(view);
        const mlir::db::CostModelSettings costModel;
        const mlir::db::RowEstimator estimator(estimation, costModel);

        mlir::db::WalkKnowledge knowledge;
        mlir::Value kept;
        for (mlir::db::ScanNodesByLabel scan : collect<mlir::db::ScanNodesByLabel>(module.get())) {
            estimator.scanNodes(scan.getResult(), scan.getLabels(), knowledge);
        }

        for (mlir::db::Output output : collect<mlir::db::Output>(module.get())) {
            kept = output->getOperand(0);
        }

        const auto nodeOf = [](mlir::Value column) {
            return column;
        };

        return estimator.getPredicateSelectivity(kept, nodeOf, knowledge);
    }

    IRContext _context;
    std::unique_ptr<Graph> _graph;
};

TEST_F(NullAwarePredicateSelectivityTest, negatedEqualityKeepsOnlyTheNodesHoldingAnotherValue) {
    const std::string_view body = R"mlir(
  %eq = db.eq %adob, %remy : (!db.column<!storage.nullable<!storage.string>>, !db.column<!storage.string>) -> !db.column<!storage.bool>
  %kept = db.not %eq : (!db.column<!storage.bool>) -> !db.column<!storage.bool>)mlir";

    EXPECT_DOUBLE_EQ(estimateShare(body), 3.0 / 8);
}

TEST_F(NullAwarePredicateSelectivityTest, membershipInALiteralListKeepsAtMostTheNodesHoldingTheProperty) {
    const std::string_view body = R"mlir(
  %dobs = db.make_list(%remy, %adam) : (!db.column<!storage.string>, !db.column<!storage.string>) -> !db.column<!storage.list<!storage.string>>
  %kept = db.in %adob, %dobs : (!db.column<!storage.nullable<!storage.string>>, !db.column<!storage.list<!storage.string>>) -> !db.column<!storage.bool>)mlir";

    EXPECT_DOUBLE_EQ(estimateShare(body), 0.5 * (1 - 0.75 * 0.75));
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
