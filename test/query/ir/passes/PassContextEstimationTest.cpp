#include <gtest/gtest.h>

#include <stddef.h>

#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"
#include "llvm/Support/raw_ostream.h"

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

namespace {

constexpr std::string_view HUB_TO_TARGET = "MATCH (h:Hub)-->(t:Target) RETURN h, t";
constexpr std::string_view SCAN_SOURCE_INDEX = "db.scan_out_edges_by_label_src_tgt([\"Hub\"], [\"Target\"])";
constexpr std::string_view SCAN_TARGET_INDEX = "db.scan_in_edges_by_label_src_tgt([\"Hub\"], [\"Target\"])";

}

// The passes read the graph's counts from the estimation in their context, not from the
// view the query was analyzed against.
class PassContextEstimationTest : public TuringTest {
protected:
    void initialize() override {
        _jobSystem = std::make_unique<JobSystem>();
        _jobSystem->init();

        _hubHeavy = Graph::create();
        buildGraph(_hubHeavy.get(), true);

        _targetHeavy = Graph::create();
        buildGraph(_targetHeavy.get(), false);
    }

    void terminate() override {
        _jobSystem->terminate();
    }

    // 1 Hub node, 100 Leaf nodes and 5 Target nodes, the hub linking to every Target node,
    // and the 100 Leaf nodes linked from the hub or to the first Target node.
    void buildGraph(Graph* graph, bool hubLinksLeaves) {
        auto change = graph->newChange();
        auto* commitBuilder = change->access().getTip();
        auto& builder = commitBuilder->newBuilder();
        auto& metadata = builder.getMetadata();

        const LabelSet hubLabelSet = LabelSet::fromList({metadata.getOrCreateLabel("Hub")});
        const LabelSet leafLabelSet = LabelSet::fromList({metadata.getOrCreateLabel("Leaf")});
        const LabelSet targetLabelSet = LabelSet::fromList({metadata.getOrCreateLabel("Target")});
        const EdgeTypeID linksType = metadata.getOrCreateEdgeType("LINKS");

        const NodeID hub = builder.addNode(hubLabelSet);

        std::vector<NodeID> targets;
        for (size_t target = 0; target < 5; target++) {
            targets.push_back(builder.addNode(targetLabelSet));
            builder.addEdge(linksType, hub, targets.back());
        }

        for (size_t leaf = 0; leaf < 100; leaf++) {
            const NodeID leafNode = builder.addNode(leafLabelSet);
            if (hubLinksLeaves) {
                builder.addEdge(linksType, hub, leafNode);
            } else {
                builder.addEdge(linksType, leafNode, targets.front());
            }
        }

        const auto submitResult = change->access().submit(*_jobSystem);
        ASSERT_TRUE(submitResult);
    }

    // The db program the pipeline leaves for a query analyzed against @p analyzed
    void generate(std::string_view query, Graph* analyzed, const mlir::db::DBPassContext& context, std::string& program) {
        const FrozenCommitTx transaction = analyzed->openTransaction();
        const GraphReader reader = transaction.readGraph();
        const GraphView view = reader.getView();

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

        program.clear();
        llvm::raw_string_ostream stream(program);
        module.print(stream);
    }

    // The program for a query analyzed against @p analyzed, its passes counting with an
    // estimation over @p estimated
    void generateEstimated(std::string_view query, Graph* analyzed, Graph* estimated, std::string& program) {
        const FrozenCommitTx transaction = estimated->openTransaction();
        const GraphReader reader = transaction.readGraph();
        const CardinalityEstimation estimation(reader.getView());
        const mlir::db::DBPassContext context {._estimation = &estimation};

        generate(query, analyzed, context, program);
    }

    std::unique_ptr<JobSystem> _jobSystem;
    std::unique_ptr<Graph> _hubHeavy;
    std::unique_ptr<Graph> _targetHeavy;
};

TEST_F(PassContextEstimationTest, hubHeavyCountsWalkTheTargetIndex) {
    std::string program;
    generateEstimated(HUB_TO_TARGET, _targetHeavy.get(), _hubHeavy.get(), program);

    EXPECT_NE(program.find(SCAN_TARGET_INDEX), std::string::npos) << program;
}

TEST_F(PassContextEstimationTest, targetHeavyCountsWalkTheSourceIndex) {
    std::string program;
    generateEstimated(HUB_TO_TARGET, _hubHeavy.get(), _targetHeavy.get(), program);

    EXPECT_NE(program.find(SCAN_SOURCE_INDEX), std::string::npos) << program;
}

TEST_F(PassContextEstimationTest, noEstimationKeepsTheScannedIndex) {
    const mlir::db::DBPassContext context;

    std::string program;
    generate(HUB_TO_TARGET, _hubHeavy.get(), context, program);

    EXPECT_NE(program.find(SCAN_SOURCE_INDEX), std::string::npos) << program;
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
