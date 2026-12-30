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

// simpledb has 8 Person nodes. Only Remy and Adam hold an age, both 32, and only Remy, Adam,
// Maxime and Luc hold a dob, each a different one
class SparsePropertyRowEstimateTest : public TuringTest {
protected:
    void initialize() override {
        _graph = Graph::create();
        SimpleGraph::createSimpleGraph(_graph.get());

        _context.getOrLoadDialect<mlir::func::FuncDialect>();
        _context.getOrLoadDialect<mlir::storage::Storage>();
        _context.getOrLoadDialect<mlir::db::DB>();
    }

    double estimateScan(std::string_view scan) {
        const std::string program = "func.func @main() {\n  %a = " + std::string(scan)
                                  + " : !db.column<!storage.node_id>\n  db.output(%a) : !db.column<!storage.node_id>\n  return\n}\n";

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
        const auto scans = collect<mlir::db::ScanNodesByPropertyValue>(module.get());
        EXPECT_EQ(scans.size(), 1u);

        return scans.empty() ? -1 : estimator.scanNodesByPropertyValue(scans.front(), knowledge);
    }

    IRContext _context;
    std::unique_ptr<Graph> _graph;
};

TEST_F(SparsePropertyRowEstimateTest, sharesTheValueAmongTheNodesHoldingTheProperty) {
    EXPECT_DOUBLE_EQ(estimateScan("db.scan_nodes_by_property_value(\"age\", 32 : i64, [\"Person\"])"), 2);
    EXPECT_DOUBLE_EQ(estimateScan("db.scan_nodes_by_property_value(\"dob\", \"18/01\" : !storage.string, [\"Person\"])"), 1);
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
