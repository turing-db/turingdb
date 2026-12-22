#include <gtest/gtest.h>

#include <stddef.h>

#include <memory>
#include <optional>
#include <string>
#include <vector>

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
#include "NestedFactorsProgram.h"
#include "TuringTest.h"

using namespace db;
using namespace turing::test;

// The rows a db.dependent_join makes per row it reads: the rows its factor makes per key, which
// an estimate works out once for each factor it reaches
class DependentRowEstimateTest : public TuringTest {
protected:
    void initialize() override {
        _graph = Graph::create();
        SimpleGraph::createSimpleGraph(_graph.get());

        _context.getOrLoadDialect<mlir::func::FuncDialect>();
        _context.getOrLoadDialect<mlir::storage::Storage>();
        _context.getOrLoadDialect<mlir::db::DB>();
    }

    // The rows per row of each join of the nested factors of @param depth levels, factor 0's
    // joins first and the last factor's join last
    void estimateJoins(size_t depth, std::vector<double>& rows) {
        std::string program;
        writeNestedFactorsProgram(depth, program);

        const mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(program,
                                                                                                mlir::ParserConfig(&_context));
        ASSERT_TRUE(module);

        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        const GraphView view = reader.getView();

        const CardinalityEstimation estimation(view);
        const mlir::db::CostModelSettings costModel;
        const mlir::db::RowEstimator estimator(estimation, costModel);

        mlir::db::WalkKnowledge knowledge;
        for (mlir::db::DependentJoin join : collect<mlir::db::DependentJoin>(module.get())) {
            const std::optional<double> joinRows = mlir::db::estimateRowMultiplier(join, estimator, knowledge);
            ASSERT_TRUE(joinRows.has_value());
            rows.push_back(*joinRows);
        }
    }

    IRContext _context;
    std::unique_ptr<Graph> _graph;
};

TEST_F(DependentRowEstimateTest, squaresTheRowsOfAFactorJoinedTwice) {
    std::vector<double> rows;
    estimateJoins(2, rows);
    ASSERT_EQ(rows.size(), 5);

    const double hopRows = rows[0];
    EXPECT_GT(hopRows, 0);
    EXPECT_DOUBLE_EQ(rows[1], hopRows);
    EXPECT_DOUBLE_EQ(rows[2], hopRows * hopRows);
    EXPECT_DOUBLE_EQ(rows[3], hopRows * hopRows);
    EXPECT_DOUBLE_EQ(rows[4], hopRows * hopRows * hopRows * hopRows);
}

TEST_F(DependentRowEstimateTest, walksEachNestedFactorOncePerEstimate) {
    std::vector<double> rows;
    estimateJoins(40, rows);

    EXPECT_EQ(rows.size(), 81);
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
