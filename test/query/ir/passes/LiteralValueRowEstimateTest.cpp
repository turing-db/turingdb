#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <string_view>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/Parser/Parser.h"

#include "Graph.h"
#include "JobSystem.h"
#include "reader/GraphReader.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"
#include "writers/GraphWriter.h"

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

// 10 Person nodes in one commit: 7 live in Glasgow, 2 in Paris and 1 in Rome. Six hold a score
// of 1.0, one a score of 2.5, and three no score
class LiteralValueRowEstimateTest : public TuringTest {
protected:
    void initialize() override {
        _jobSystem = std::make_unique<JobSystem>();
        _jobSystem->init();

        _graph = Graph::create();

        GraphWriter writer(_graph.get(), _jobSystem.get());
        for (size_t person = 0; person < 10; person++) {
            const NodeID node = writer.addNode({"Person"});
            const char* city = person < 7 ? "Glasgow" : person < 9 ? "Paris" : "Rome";
            writer.addNodeProperty<types::String>(node, "city", std::string_view {city});

            if (person < 6) {
                writer.addNodeProperty<types::Double>(node, "score", 1.0);
            } else if (person == 6) {
                writer.addNodeProperty<types::Double>(node, "score", 2.5);
            }
        }
        ASSERT_TRUE(writer.submit());

        _context.getOrLoadDialect<mlir::func::FuncDialect>();
        _context.getOrLoadDialect<mlir::storage::Storage>();
        _context.getOrLoadDialect<mlir::db::DB>();
    }

    void terminate() override {
        _jobSystem->terminate();
    }

    mlir::OwningOpRef<mlir::ModuleOp> parse(const std::string& program) {
        mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(program,
                                                                                          mlir::ParserConfig(&_context));
        EXPECT_TRUE(module);

        return module;
    }

    double estimateScan(std::string_view scan) {
        const mlir::OwningOpRef<mlir::ModuleOp> module = parse("func.func @main() {\n  %a = " + std::string(scan)
                                                               + " : !db.column<!storage.node_id>\n  db.output(%a) : !db.column<!storage.node_id>\n  return\n}\n");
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

    // The share of the Person nodes %a the predicate @param predicate over their city %city keeps
    double estimateShare(std::string_view predicate) {
        const mlir::OwningOpRef<mlir::ModuleOp> module = parse(R"mlir(
func.func @main() {
  %a = db.scan_nodes_by_label(["Person"]) : !db.column<!storage.node_id>
  %city = db.get_node_properties(%a, "city") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  %glasgow = db.constant("Glasgow" : !storage.string)
  %kept = )mlir" + std::string(predicate) + R"mlir( -> !db.column<!storage.bool>
  db.output(%kept) : !db.column<!storage.bool>
  return
}
)mlir");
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
        for (mlir::db::ScanNodesByLabel scan : collect<mlir::db::ScanNodesByLabel>(module.get())) {
            estimator.scanNodes(scan.getResult(), scan.getLabels(), knowledge);
        }

        mlir::Value kept;
        for (mlir::db::Output output : collect<mlir::db::Output>(module.get())) {
            kept = output->getOperand(0);
        }

        const auto nodeOf = [](mlir::Value column) {
            return column;
        };

        return estimator.getPredicateSelectivity(kept, nodeOf, knowledge);
    }

    std::unique_ptr<JobSystem> _jobSystem;
    IRContext _context;
    std::unique_ptr<Graph> _graph;
};

TEST_F(LiteralValueRowEstimateTest, scanCountsTheNodesHoldingTheLiteral) {
    EXPECT_DOUBLE_EQ(estimateScan("db.scan_nodes_by_property_value(\"city\", \"Glasgow\" : !storage.string, [\"Person\"])"), 7);
    EXPECT_DOUBLE_EQ(estimateScan("db.scan_nodes_by_property_value(\"city\", \"Paris\" : !storage.string, [\"Person\"])"), 2);
}

TEST_F(LiteralValueRowEstimateTest, scanReadsAnIntegerLiteralAsTheStoredDouble) {
    EXPECT_DOUBLE_EQ(estimateScan("db.scan_nodes_by_property_value(\"score\", 1 : i64, [\"Person\"])"), 6);
}

TEST_F(LiteralValueRowEstimateTest, equalityToAConstantKeepsTheNodesHoldingIt) {
    EXPECT_DOUBLE_EQ(estimateShare("db.eq %city, %glasgow : (!db.column<!storage.nullable<!storage.string>>, !db.column<!storage.string>)"), 7.0 / 10);
    EXPECT_DOUBLE_EQ(estimateShare("db.eq %glasgow, %city : (!db.column<!storage.string>, !db.column<!storage.nullable<!storage.string>>)"), 7.0 / 10);
}

TEST_F(LiteralValueRowEstimateTest, inequalityToAConstantKeepsTheNodesHoldingAnotherValue) {
    EXPECT_DOUBLE_EQ(estimateShare("db.neq %city, %glasgow : (!db.column<!storage.nullable<!storage.string>>, !db.column<!storage.string>)"), 3.0 / 10);
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
