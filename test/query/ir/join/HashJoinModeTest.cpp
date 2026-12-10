#include <gtest/gtest.h>

#include <stddef.h>

#include <memory>
#include <string>
#include <string_view>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"
#include "llvm/Support/raw_ostream.h"

#include "Graph.h"
#include "IRContext.h"
#include "JobSystem.h"
#include "metadata/LabelSet.h"
#include "metadata/PropertyType.h"
#include "reader/GraphReader.h"
#include "versioning/Change.h"
#include "versioning/CommitBuilder.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"
#include "writers/DataPartBuilder.h"
#include "writers/MetadataBuilder.h"

#include "CardinalityEstimation.h"
#include "CypherAnalyzer.h"
#include "CypherAST.h"
#include "CypherParser.h"

#include "DBDialect.h"
#include "DBPasses.h"
#include "DBProgramGenerator.h"
#include "NLDialect.h"
#include "StorageDialect.h"

#include "TuringTest.h"

using namespace db;
using namespace turing::test;

using mlir::db::DBPassContext;
using mlir::db::HashJoinMode;

class HashJoinModeTest : public TuringTest {
protected:
    void initialize() override {
        _jobSystem = std::make_unique<JobSystem>();
        _jobSystem->init();
    }

    void terminate() override {
        _jobSystem->terminate();
    }

    void buildGraph(size_t nodeCount) {
        _graph = Graph::create();

        auto change = _graph->newChange();
        auto* commitBuilder = change->access().getTip();
        auto& builder = commitBuilder->newBuilder();
        auto& metadata = builder.getMetadata();

        const LabelID pointLabel = metadata.getOrCreateLabel("Point");
        const PropertyTypeID nameID = metadata.getOrCreatePropertyType("name", ValueType::String)._id;
        const LabelSet pointLabelSet = LabelSet::fromList({pointLabel});

        for (size_t node = 0; node < nodeCount; node++) {
            const NodeID nodeID = builder.addNode(pointLabelSet);
            builder.addNodeProperty<types::String>(nodeID, nameID, "point" + std::to_string(node));
        }

        const auto submitResult = change->access().submit(*_jobSystem);
        ASSERT_TRUE(submitResult);
    }

    bool fuses(HashJoinMode mode, bool estimates) {
        const std::string_view query = "MATCH (n), (m) WHERE n.name = m.name RETURN n, m";

        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        const GraphView view = reader.getView();
        const CardinalityEstimation estimation(view);
        const DBPassContext context {._estimation = estimates ? &estimation : nullptr, ._settings = {._hashJoinMode = mode}};

        CypherAST ast(nullptr, query);
        CypherParser parser(&ast);
        parser.parse(query);

        CypherAnalyzer analyzer(&ast, view);
        analyzer.analyze();

        IRContext mlirContext;
        mlirContext.getOrLoadDialect<mlir::func::FuncDialect>();
        mlirContext.getOrLoadDialect<mlir::storage::Storage>();
        mlirContext.getOrLoadDialect<mlir::db::DB>();
        mlirContext.getOrLoadDialect<mlir::nl::NL>();

        mlir::OpBuilder builder(&mlirContext);
        mlir::OwningOpRef<mlir::ModuleOp> owningModule = mlir::ModuleOp::create(builder.getUnknownLoc());
        mlir::ModuleOp module = owningModule.get();

        DBProgramGenerator generator(&module, nullptr, context);
        generator.generate(&ast);

        std::string program;
        llvm::raw_string_ostream stream(program);
        module.print(stream);

        return program.find("db.hash_join") != std::string::npos;
    }

    std::unique_ptr<JobSystem> _jobSystem;
    std::unique_ptr<Graph> _graph;
};

TEST_F(HashJoinModeTest, defaultsToCostBased) {
    const DBPassContext context;
    EXPECT_EQ(context._settings._hashJoinMode, HashJoinMode::COST_BASED);
}

// 18 nodes make 324 pairs, which the cost model keeps as a product, and 400 nodes make
// 160000, which it fuses
TEST_F(HashJoinModeTest, costBasedFollowsTheEstimate) {
    buildGraph(18);
    EXPECT_FALSE(fuses(HashJoinMode::COST_BASED, true));

    buildGraph(400);
    EXPECT_TRUE(fuses(HashJoinMode::COST_BASED, true));
}

TEST_F(HashJoinModeTest, costBasedFusesWithNoGraph) {
    buildGraph(18);
    EXPECT_TRUE(fuses(HashJoinMode::COST_BASED, false));
}

TEST_F(HashJoinModeTest, alwaysFusesTheSmallestProduct) {
    buildGraph(18);
    EXPECT_TRUE(fuses(HashJoinMode::ALWAYS, true));
    EXPECT_TRUE(fuses(HashJoinMode::ALWAYS, false));
}

TEST_F(HashJoinModeTest, neverFusesTheLargestProduct) {
    buildGraph(400);
    EXPECT_FALSE(fuses(HashJoinMode::NEVER, true));
    EXPECT_FALSE(fuses(HashJoinMode::NEVER, false));
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
