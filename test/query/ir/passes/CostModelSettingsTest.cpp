#include <gtest/gtest.h>

#include <stddef.h>

#include <memory>
#include <string>
#include <string_view>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/IR/OwningOpRef.h"

#include "DBCostModelSettings.h"
#include "DBDialect.h"
#include "DBOps.h"
#include "DBPasses.h"
#include "DBProgramGenerator.h"
#include "IRContext.h"
#include "NLDialect.h"
#include "StorageDialect.h"

#include "CardinalityEstimation.h"
#include "CypherAST.h"
#include "CypherAnalyzer.h"
#include "CypherParser.h"
#include "Graph.h"
#include "SimpleGraph.h"
#include "SystemAccessor.h"
#include "SystemManager.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"

#include "TuringTest.h"
#include "TuringTestEnv.h"

using namespace db;
using namespace turing::test;

using mlir::db::CostModelSettings;
using mlir::db::DBPassContext;

class CostModelSettingsTest : public TuringTest {
public:
    void initialize() override {
        _env = TuringTestEnv::create(fs::Path {_outDir} / "turing");

        SystemAccessor system = _env->getSystemManager().accessUnique();
        _graph = system.createGraph(_graphName);
        SimpleGraph::createSimpleGraph(_graph);

        _context.getOrLoadDialect<mlir::func::FuncDialect>();
        _context.getOrLoadDialect<mlir::storage::Storage>();
        _context.getOrLoadDialect<mlir::db::DB>();
        _context.getOrLoadDialect<mlir::nl::NL>();
    }

protected:
    void generate(std::string_view query, const CostModelSettings& costModel, mlir::OwningOpRef<mlir::ModuleOp>& module) {
        SystemAccessor system = _env->getSystemManager().accessUnique();
        const ProcedureManager* procedures = system.getProcedures();

        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphView view = transaction.viewGraph();

        CypherAST ast(procedures, query);

        CypherParser parser(&ast);
        parser.parse(query);

        CypherAnalyzer analyzer(&ast, view);
        analyzer.analyze();

        module = mlir::ModuleOp::create(mlir::UnknownLoc::get(&_context));
        mlir::ModuleOp moduleOp = module.get();

        const CardinalityEstimation estimation(view);
        const DBPassContext passContext {._estimation = &estimation, ._settings = {._costModel = costModel}};
        DBProgramGenerator generator(&moduleOp, nullptr, passContext);
        generator.generate(&ast);
    }

    bool fusesHashJoin(const CostModelSettings& costModel) {
        mlir::OwningOpRef<mlir::ModuleOp> module;
        generate("MATCH (n), (m) WHERE n.name = m.name RETURN n, m", costModel, module);

        bool fuses = false;
        module->walk([&fuses](mlir::db::HashJoin) {
            fuses = true;
        });

        return fuses;
    }

    // Whether every read of @param property reads a column a filter keeps
    bool readsOverFilteredRows(std::string_view query, std::string_view property, const CostModelSettings& costModel) {
        mlir::OwningOpRef<mlir::ModuleOp> module;
        generate(query, costModel, module);

        size_t reads = 0;
        size_t filteredReads = 0;
        module->walk([&property, &reads, &filteredReads](mlir::db::GetNodeProperties read) {
            if (read.getProperty() != llvm::StringRef(property)) {
                return;
            }

            reads++;
            if (read->getOperand(0).getDefiningOp<mlir::db::FilterOp>()) {
                filteredReads++;
            }
        });

        return reads > 0 && filteredReads == reads;
    }

    const std::string _graphName {"simpledb"};
    std::unique_ptr<TuringTestEnv> _env;
    Graph* _graph {nullptr};
    IRContext _context;
};

TEST_F(CostModelSettingsTest, defaultsAreTheFormerConstants) {
    const DBPassContext context;
    const CostModelSettings& costModel = context._settings._costModel;

    EXPECT_EQ(costModel._smallCartesianThreshold, 100000u);
    EXPECT_EQ(costModel._valueHashJoinLimitRatio, 200u);
    EXPECT_EQ(costModel._maxLimitForValueHashJoinHeuristic, 10000u);
    EXPECT_EQ(costModel._rangeSelectivity, 1.0 / 3.0);
    EXPECT_EQ(costModel._membershipSelectivityCeiling, 0.5);
    EXPECT_EQ(costModel._stringMatchSelectivity, 0.005);
    EXPECT_EQ(costModel._defaultDistinctValues, 200.0);
    EXPECT_EQ(costModel._booleanDistinctValues, 2.0);
    EXPECT_EQ(costModel._uncountableRows, 10.0);
    EXPECT_EQ(costModel._storageReadRowCost, 10.0);
    EXPECT_EQ(costModel._stringTestRowCost, 3.0);
    EXPECT_EQ(costModel._membershipElementRowCost, 5.0);
    EXPECT_EQ(costModel._containerBuildRowCost, 15.0);
    EXPECT_EQ(costModel._vectorFunctionRowCost, 40.0);
    EXPECT_EQ(costModel._filterRowCost, 1.0);
    EXPECT_EQ(costModel._filterCopyCost, 1.0);
    EXPECT_EQ(costModel._filterStageCost, 0.05);
    EXPECT_EQ(costModel._rerootGainFactor, 1.3);
}

// simpledb's 18 nodes make 324 pairs: fewer than the default threshold keeps as a product,
// more than a threshold of 300
TEST_F(CostModelSettingsTest, fuseHashJoinReadsTheCartesianThreshold) {
    CostModelSettings costModel;
    EXPECT_FALSE(fusesHashJoin(costModel));

    costModel._smallCartesianThreshold = 300;
    EXPECT_TRUE(fusesHashJoin(costModel));
}

// No Interest holds a dob, so the commit has no statistic of it. With 1.25 distinct values,
// an inequality keeps a fifth of the rows, fewer than a range's third: it runs first, and the
// age is read over the rows it keeps instead of the dob over the rows the range keeps
TEST_F(CostModelSettingsTest, stageFilterConjunctsReadsTheDefaultDistinctValues) {
    const std::string_view query = "MATCH (n:Interest) WHERE n.age > 30 AND n.dob <> '18/01' RETURN count(n)";

    CostModelSettings costModel;
    EXPECT_TRUE(readsOverFilteredRows(query, "dob", costModel));
    EXPECT_FALSE(readsOverFilteredRows(query, "age", costModel));

    costModel._defaultDistinctValues = 1.25;
    EXPECT_TRUE(readsOverFilteredRows(query, "age", costModel));
    EXPECT_FALSE(readsOverFilteredRows(query, "dob", costModel));
}

// A prefix test keeps 1 row in 200, so it runs before the range and the age is read over the
// rows it keeps, unless testing a string costs 100 comparisons
TEST_F(CostModelSettingsTest, stageFilterConjunctsReadsTheRowCosts) {
    const std::string_view query = "MATCH (n:Person) WHERE n.age > 30 AND n.name STARTS WITH 'R' RETURN count(n)";

    CostModelSettings costModel;
    EXPECT_TRUE(readsOverFilteredRows(query, "age", costModel));
    EXPECT_FALSE(readsOverFilteredRows(query, "name", costModel));

    costModel._stringTestRowCost = 100.0;
    EXPECT_TRUE(readsOverFilteredRows(query, "name", costModel));
    EXPECT_FALSE(readsOverFilteredRows(query, "age", costModel));
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
