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
#include "mlir/Pass/Pass.h"
#include "mlir/Pass/PassManager.h"
#include "llvm/ADT/DenseMap.h"
#include "llvm/ADT/SmallVector.h"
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

#include "DBCostModelSettings.h"
#include "DBDialect.h"
#include "DBOps.h"
#include "DBPasses.h"
#include "DBRowEstimator.h"
#include "StorageDialect.h"

#include "IRTestOps.h"
#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

// MATCH (a:A) WHERE size([y IN range(1, 20) WHERE y > a.age | [y, a.age]]) > 3
// MATCH (a)-[:R]->(b) RETURN b
const char* const comprehensionBeforeAHopProgram = R"mlir(
func.func @main() {
  %0 = db.scan_nodes_by_label(["A"]) : !db.column<!storage.node_id>
  %1 = db.constant(1 : i64)
  %2 = db.constant(20 : i64)
  %3 = db.range(%1, %2) : (!db.column<i64>, !db.column<i64>) -> !db.column<!storage.list<i64>>
  %4 = db.get_node_properties(%0, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %5 = db.list_comprehension(%3, {%4}) {
  ^bb0(%arg0: !db.column<none>, %arg1: !db.column<ui64>, %arg2: !db.column<!storage.nullable<i64>>):
    %14 = db.gt %arg0, %arg2 : (!db.column<none>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>
    %15:3 = db.filter(%14, {%arg0, %arg1, %arg2}) : (!db.column<!storage.bool>, !db.column<none>, !db.column<ui64>, !db.column<!storage.nullable<i64>>) -> (!db.column<none>, !db.column<ui64>, !db.column<!storage.nullable<i64>>)
    %16 = db.make_list(%15#0, %15#2) : (!db.column<none>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.list<none>>
    db.comprehension_yield tag %15#1, %16 : !db.column<!storage.list<none>>
  } : (!db.column<!storage.list<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.nullable<!storage.list<none>>>
  %6 = db.size(%5) : (!db.column<!storage.nullable<!storage.list<none>>>) -> !db.column<!storage.nullable<i64>>
  %7 = db.constant(3 : i64)
  %8 = db.gt %6, %7 : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  %9 = db.filter(%8, {%0}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>
  %10, %11, %12, %13 = db.get_out_edges_by_type(%9, ["R"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  db.output(%13) names ["b"] : !db.column<!storage.node_id>
  return
}
)mlir";

// MATCH (a:A) WHERE size([y IN range(1, 20) WHERE y > a.age | [y, a.age]]) > 3
// AND size([y IN range(1, 15) | [y, a.age]]) > 3 RETURN a
const char* const twoComprehensionsProgram = R"mlir(
func.func @main() {
  %0 = db.scan_nodes_by_label(["A"]) : !db.column<!storage.node_id>
  %1 = db.constant(1 : i64)
  %2 = db.constant(20 : i64)
  %3 = db.range(%1, %2) : (!db.column<i64>, !db.column<i64>) -> !db.column<!storage.list<i64>>
  %4 = db.get_node_properties(%0, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %5 = db.list_comprehension(%3, {%4}) {
  ^bb0(%arg0: !db.column<none>, %arg1: !db.column<ui64>, %arg2: !db.column<!storage.nullable<i64>>):
    %18 = db.gt %arg0, %arg2 : (!db.column<none>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>
    %19:3 = db.filter(%18, {%arg0, %arg1, %arg2}) : (!db.column<!storage.bool>, !db.column<none>, !db.column<ui64>, !db.column<!storage.nullable<i64>>) -> (!db.column<none>, !db.column<ui64>, !db.column<!storage.nullable<i64>>)
    %20 = db.make_list(%19#0, %19#2) : (!db.column<none>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.list<none>>
    db.comprehension_yield tag %19#1, %20 : !db.column<!storage.list<none>>
  } : (!db.column<!storage.list<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.nullable<!storage.list<none>>>
  %6 = db.size(%5) : (!db.column<!storage.nullable<!storage.list<none>>>) -> !db.column<!storage.nullable<i64>>
  %7 = db.constant(3 : i64)
  %8 = db.gt %6, %7 : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  %9 = db.constant(1 : i64)
  %10 = db.constant(15 : i64)
  %11 = db.range(%9, %10) : (!db.column<i64>, !db.column<i64>) -> !db.column<!storage.list<i64>>
  %12 = db.list_comprehension(%11, {%4}) {
  ^bb0(%arg0: !db.column<none>, %arg1: !db.column<ui64>, %arg2: !db.column<!storage.nullable<i64>>):
    %18 = db.make_list(%arg0, %arg2) : (!db.column<none>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.list<none>>
    db.comprehension_yield tag %arg1, %18 : !db.column<!storage.list<none>>
  } : (!db.column<!storage.list<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.nullable<!storage.list<none>>>
  %13 = db.size(%12) : (!db.column<!storage.nullable<!storage.list<none>>>) -> !db.column<!storage.nullable<i64>>
  %14 = db.constant(3 : i64)
  %15 = db.gt %13, %14 : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  %16 = db.and %8, %15 : (!db.column<!storage.bool>, !db.column<!storage.bool>) -> !db.column<!storage.bool>
  %17 = db.filter(%16, {%0}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>
  db.output(%17) names ["a"] : !db.column<!storage.node_id>
  return
}
)mlir";

// MATCH (h:Hub) RETURN COUNT { (h)-[:LINK]->(m) WHERE EXISTS { (m:Special)-->() } AND
// EXISTS { (m:Special)-->() } }
const char* const siblingExistsProgram = R"mlir(
func.func @main() {
  %h = db.scan_nodes_by_label(["Hub"]) : !db.column<!storage.node_id>
  %count = db.count_subquery(%h) carries_scope {
  ^bb0(%arg0: !db.column<!storage.node_id>, %arg1: !db.column<ui64>):
    %2, %3, %4, %5, %6 = db.get_out_edges_by_type(%arg0, ["LINK"], {%arg1}) : (!db.column<!storage.node_id>, !db.column<ui64>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<ui64>)
    %7 = db.exists_subquery(%5) carries_scope {
    ^bb0(%arg2: !db.column<!storage.node_id>, %arg3: !db.column<ui64>):
      %11 = db.get_node_label_set(%arg2) : (!db.column<!storage.node_id>) -> !db.column<!storage.labelset_id>
      %12 = db.check_label_constraint(%11, ["Special"]) : (!db.column<!storage.labelset_id>) -> !db.column<!storage.bool>
      %13:2 = db.filter(%12, {%arg2, %arg3}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<ui64>) -> (!db.column<!storage.node_id>, !db.column<ui64>)
      %14, %15, %16, %17, %18 = db.get_out_edges(%13#0, {%13#1}) : (!db.column<!storage.node_id>, !db.column<ui64>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<ui64>)
      db.exists_yield %18, {}
    } : (!db.column<!storage.node_id>) -> !db.column<!storage.bool>
    %8:2 = db.filter(%7, {%6, %5}) : (!db.column<!storage.bool>, !db.column<ui64>, !db.column<!storage.node_id>) -> (!db.column<ui64>, !db.column<!storage.node_id>)
    %9 = db.exists_subquery(%8#1) carries_scope {
    ^bb0(%arg2: !db.column<!storage.node_id>, %arg3: !db.column<ui64>):
      %11 = db.get_node_label_set(%arg2) : (!db.column<!storage.node_id>) -> !db.column<!storage.labelset_id>
      %12 = db.check_label_constraint(%11, ["Special"]) : (!db.column<!storage.labelset_id>) -> !db.column<!storage.bool>
      %13:2 = db.filter(%12, {%arg2, %arg3}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<ui64>) -> (!db.column<!storage.node_id>, !db.column<ui64>)
      %14, %15, %16, %17, %18 = db.get_out_edges(%13#0, {%13#1}) : (!db.column<!storage.node_id>, !db.column<ui64>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<ui64>)
      db.exists_yield %18, {}
    } : (!db.column<!storage.node_id>) -> !db.column<!storage.bool>
    %10 = db.filter(%9, {%8#0}) : (!db.column<!storage.bool>, !db.column<ui64>) -> !db.column<ui64>
    db.count_subquery_yield %10, {}
  } : (!db.column<!storage.node_id>) -> !db.column<ui64>
  db.output(%count) names ["count"] : !db.column<ui64>
  return
}
)mlir";

// MATCH (h:Hub) RETURN COUNT { (h)-[:LINK]->(m) WHERE EXISTS { (m:Special)-->() } AND m:Special }
const char* const existsBeforeALabelTestProgram = R"mlir(
func.func @main() {
  %h = db.scan_nodes_by_label(["Hub"]) : !db.column<!storage.node_id>
  %count = db.count_subquery(%h) carries_scope {
  ^bb0(%arg0: !db.column<!storage.node_id>, %arg1: !db.column<ui64>):
    %2, %3, %4, %5, %6 = db.get_out_edges_by_type(%arg0, ["LINK"], {%arg1}) : (!db.column<!storage.node_id>, !db.column<ui64>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<ui64>)
    %7 = db.exists_subquery(%5) carries_scope {
    ^bb0(%arg2: !db.column<!storage.node_id>, %arg3: !db.column<ui64>):
      %11 = db.get_node_label_set(%arg2) : (!db.column<!storage.node_id>) -> !db.column<!storage.labelset_id>
      %12 = db.check_label_constraint(%11, ["Special"]) : (!db.column<!storage.labelset_id>) -> !db.column<!storage.bool>
      %13:2 = db.filter(%12, {%arg2, %arg3}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<ui64>) -> (!db.column<!storage.node_id>, !db.column<ui64>)
      %14, %15, %16, %17, %18 = db.get_out_edges(%13#0, {%13#1}) : (!db.column<!storage.node_id>, !db.column<ui64>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<ui64>)
      db.exists_yield %18, {}
    } : (!db.column<!storage.node_id>) -> !db.column<!storage.bool>
    %8:2 = db.filter(%7, {%6, %5}) : (!db.column<!storage.bool>, !db.column<ui64>, !db.column<!storage.node_id>) -> (!db.column<ui64>, !db.column<!storage.node_id>)
    %9 = db.get_node_label_set(%8#1) : (!db.column<!storage.node_id>) -> !db.column<!storage.labelset_id>
    %10 = db.check_label_constraint(%9, ["Special"]) : (!db.column<!storage.labelset_id>) -> !db.column<!storage.bool>
    %11 = db.filter(%10, {%8#0}) : (!db.column<!storage.bool>, !db.column<ui64>) -> !db.column<ui64>
    db.count_subquery_yield %11, {}
  } : (!db.column<!storage.node_id>) -> !db.column<ui64>
  db.output(%count) names ["count"] : !db.column<ui64>
  return
}
)mlir";

}

// A pass holding statistics costs the bodies of its ops with them, and each body starts from
// what is known at the op holding it.
//
// The graph: 20 A nodes, 19 of them with an R edge. A Hub has 10 LINK edges, to Mid nodes, 2 of
// them Special, each Mid node with a NEXT edge.
class BodyCostKnowledgeTest : public TuringTest {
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

        const auto labelSetOf = [&metadata](const char* label) {
            return LabelSet::fromList({metadata.getOrCreateLabel(label)});
        };

        const EdgeTypeID rType = metadata.getOrCreateEdgeType("R");
        const EdgeTypeID linkType = metadata.getOrCreateEdgeType("LINK");
        const EdgeTypeID nextType = metadata.getOrCreateEdgeType("NEXT");

        std::vector<NodeID> sources;
        std::vector<NodeID> ends;
        addNodes(builder, labelSetOf("A"), SOURCE_COUNT, sources);
        addNodes(builder, labelSetOf("End"), SOURCE_COUNT, ends);
        for (size_t source = 0; source + 1 < SOURCE_COUNT; source++) {
            builder.addEdge(rType, sources[source], ends[source]);
        }

        const LabelID midLabel = metadata.getOrCreateLabel("Mid");
        const LabelID specialLabel = metadata.getOrCreateLabel("Special");
        const NodeID hub = builder.addNode(labelSetOf("Hub"));
        for (size_t link = 0; link < LINKS_PER_HUB; link++) {
            const bool special = link < SPECIAL_LINKS;
            const LabelSet midLabels = special ? LabelSet::fromList({midLabel, specialLabel}) : LabelSet::fromList({midLabel});
            const NodeID mid = builder.addNode(midLabels);

            builder.addEdge(linkType, hub, mid);
            builder.addEdge(nextType, mid, ends[link]);
        }

        const auto submitResult = change->access().submit(*_jobSystem);
        ASSERT_TRUE(submitResult);
    }

    static void addNodes(DataPartBuilder& builder, const LabelSet& labels, size_t count, std::vector<NodeID>& nodes) {
        for (size_t node = 0; node < count; node++) {
            nodes.push_back(builder.addNode(labels));
        }
    }

    using PassFactory = std::unique_ptr<mlir::Pass> (*)(const mlir::db::DBPassContext*);

    // Runs the pass @param createPass makes alone over @param programText
    void runPass(const std::string& programText, PassFactory createPass, mlir::OwningOpRef<mlir::ModuleOp>& module) {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        const CardinalityEstimation estimation(reader.getView());
        const mlir::db::DBPassContext passContext {._estimation = &estimation};

        module = mlir::parseSourceString<mlir::ModuleOp>(programText, mlir::ParserConfig(&_mlirContext));
        ASSERT_TRUE(module);

        mlir::PassManager passManager(&_mlirContext);
        passManager.addPass(createPass(&passContext));
        EXPECT_TRUE(mlir::succeeded(passManager.run(*module)));
        EXPECT_TRUE(mlir::succeeded(mlir::verify(*module))) << print(*module);
    }

    // The first list comprehension of @param module, holding a filter or not
    static mlir::db::ListComprehension findComprehension(mlir::ModuleOp module, bool holdsAFilter) {
        for (mlir::db::ListComprehension comprehension : collect<mlir::db::ListComprehension>(module)) {
            bool filters = false;
            comprehension->walk([&filters](mlir::db::FilterOp filter) {
                filters = true;
            });

            if (filters == holdsAFilter) {
                return comprehension;
            }
        }

        return mlir::db::ListComprehension();
    }

    // What estimateRowCost charges per row for the count of @param programText, the labels of the
    // scan it reads known
    double costOfCount(const char* programText) {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        const CardinalityEstimation estimation(reader.getView());
        const mlir::db::RowEstimator estimator(estimation, _costModel);

        mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(programText, mlir::ParserConfig(&_mlirContext));
        EXPECT_TRUE(module);
        if (!module) {
            return -1;
        }

        mlir::db::WalkKnowledge knowledge;
        mlir::db::ScanNodesByLabel scan = collect<mlir::db::ScanNodesByLabel>(*module).front();
        mlir::db::estimateSourceRows(scan, estimator, knowledge);

        mlir::db::CountSubquery count = collect<mlir::db::CountSubquery>(*module).front();
        llvm::DenseMap<mlir::Value, bool> constantColumns;
        return mlir::db::estimateRowCost(count, &estimator, knowledge, _costModel, constantColumns);
    }

    static std::string print(mlir::ModuleOp module) {
        std::string text;
        llvm::raw_string_ostream stream(text);
        module.print(stream);
        return text;
    }

    static constexpr size_t SOURCE_COUNT = 20;
    static constexpr size_t LINKS_PER_HUB = 10;
    static constexpr size_t SPECIAL_LINKS = 2;

    const mlir::db::CostModelSettings _costModel;
    std::unique_ptr<JobSystem> _jobSystem;
    std::unique_ptr<Graph> _graph;
    IRContext _mlirContext;
};

// The WHERE keeps a third of the 20 elements, so the comprehension builds 6.7 lists and the
// conjunct costs 154, which ranks it before the R hop and its 0.95 rows. A list for each of the 20
// elements would cost it 354 and send it past the hop.
TEST_F(BodyCostKnowledgeTest, migrationTestsBeforeTheHopAComprehensionWhoseWhereKeepsFewElements) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    runPass(comprehensionBeforeAHopProgram, mlir::db::createMigrateFilterConjuncts, module);
    ASSERT_TRUE(module);

    mlir::db::ListComprehension comprehension = findComprehension(*module, true);
    mlir::db::GetOutEdgesByType hop = collect<mlir::db::GetOutEdgesByType>(*module).front();
    ASSERT_TRUE(comprehension);
    EXPECT_TRUE(comprehension->isBeforeInBlock(hop)) << print(*module);
}

// Both conjuncts keep a third of the rows. The first builds lists for the third of its 20 elements
// its WHERE keeps and costs 153, the second builds 15 and costs 238, so the first runs first. A
// list for each of the 20 would cost the first 353.
TEST_F(BodyCostKnowledgeTest, stagingTestsFirstAComprehensionWhoseWhereKeepsFewElements) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    runPass(twoComprehensionsProgram, mlir::db::createStageFilterConjuncts, module);
    ASSERT_TRUE(module);

    llvm::SmallVector<mlir::db::FilterOp> filters = collect<mlir::db::FilterOp>(*module);
    mlir::db::ListComprehension filtered = findComprehension(*module, true);
    mlir::db::ListComprehension unfiltered = findComprehension(*module, false);
    ASSERT_TRUE(filtered && unfiltered);

    mlir::db::FilterOp firstStage;
    for (mlir::db::FilterOp filter : filters) {
        if (filter->getBlock() == unfiltered->getBlock()) {
            firstStage = filter;
            break;
        }
    }

    ASSERT_TRUE(firstStage);
    EXPECT_TRUE(filtered->isBeforeInBlock(firstStage)) << print(*module);
    EXPECT_TRUE(firstStage->isBeforeInBlock(unfiltered)) << print(*module);
}

// Each EXISTS runs on the 10 Mid nodes of a hub and keeps the 2 Special ones for its last hop.
// Neither EXISTS's label test makes every Mid node Special for the other.
TEST_F(BodyCostKnowledgeTest, costsEachSiblingBodyFromTheKnowledgeOfItsOp) {
    const double storageRead = _costModel._storageReadRowCost;
    const double mids = LINKS_PER_HUB;
    const double specials = SPECIAL_LINKS;
    const double countBody = storageRead + mids * 4.0;
    const double existsBody = mids * (storageRead + 2.0) + specials * storageRead;

    EXPECT_DOUBLE_EQ(costOfCount(siblingExistsProgram), 1.0 + countBody + 2.0 * existsBody);
}

// The label test after the EXISTS does not make every Mid node Special inside it
TEST_F(BodyCostKnowledgeTest, costsANestedBodyFromTheKnowledgeAtItsOp) {
    const double storageRead = _costModel._storageReadRowCost;
    const double mids = LINKS_PER_HUB;
    const double specials = SPECIAL_LINKS;
    const double countBody = storageRead + mids * (2.0 + storageRead + 2.0);
    const double existsBody = mids * (storageRead + 2.0) + specials * storageRead;

    EXPECT_DOUBLE_EQ(costOfCount(existsBeforeALabelTestProgram), 1.0 + countBody + existsBody);
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
