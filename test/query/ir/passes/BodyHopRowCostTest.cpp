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
#include "llvm/ADT/DenseMap.h"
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

// MATCH (:Source)-[:TO]->(k:Key)-[:HAS]->(h:Hub) RETURN COUNT { (h)-->(m)-->(l) }: 300 rows on
// 3 keys, and the body's second hop runs once for each of the 20 rows its first hop makes
const char* const countOverTwoHopsProgram = R"mlir(
func.func @main() {
  %s = db.scan_nodes_by_label(["Source"]) : !db.column<!storage.node_id>
  %s1, %e0, %t0, %k = db.get_out_edges_by_type_and_label(%s, ["TO"], ["Key"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %k1, %e1, %t1, %h = db.get_out_edges_by_type_and_label(%k, ["HAS"], ["Hub"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %count = db.count_subquery(%h) carries_scope {
  ^bb0(%hub: !db.column<!storage.node_id>, %tag: !db.column<ui64>):
    %h2, %e2, %t2, %m, %tag2 = db.get_out_edges(%hub, {%tag}) : (!db.column<!storage.node_id>, !db.column<ui64>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<ui64>)
    %m2, %e3, %t3, %l, %tag3 = db.get_out_edges(%m, {%tag2}) : (!db.column<!storage.node_id>, !db.column<ui64>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<ui64>)
    db.count_subquery_yield %tag3, {}
  } : (!db.column<!storage.node_id>) -> !db.column<ui64>
  db.output(%count) names ["count"] : !db.column<ui64>
  return
}
)mlir";

// MATCH (h:Hub) RETURN COUNT { (h)-->(m)-->(l) }
const char* const hubCountProgram = R"mlir(
func.func @main() {
  %h = db.scan_nodes_by_label(["Hub"]) : !db.column<!storage.node_id>
  %count = db.count_subquery(%h) carries_scope {
  ^bb0(%hub: !db.column<!storage.node_id>, %tag: !db.column<ui64>):
    %h2, %e2, %t2, %m, %tag2 = db.get_out_edges(%hub, {%tag}) : (!db.column<!storage.node_id>, !db.column<ui64>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<ui64>)
    %m2, %e3, %t3, %l, %tag3 = db.get_out_edges(%m, {%tag2}) : (!db.column<!storage.node_id>, !db.column<ui64>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<ui64>)
    db.count_subquery_yield %tag3, {}
  } : (!db.column<!storage.node_id>) -> !db.column<ui64>
  db.output(%count) names ["count"] : !db.column<ui64>
  return
}
)mlir";

// MATCH (h:Hub) RETURN COUNT { (h)-->(m:Mid)-->(l) WHERE m.rank > 3 }: the second hop reads the
// rows the filter keeps
const char* const hubFilteredCountProgram = R"mlir(
func.func @main() {
  %h = db.scan_nodes_by_label(["Hub"]) : !db.column<!storage.node_id>
  %count = db.count_subquery(%h) carries_scope {
  ^bb0(%hub: !db.column<!storage.node_id>, %tag: !db.column<ui64>):
    %h2, %e2, %t2, %m, %tag2 = db.get_out_edges(%hub, {%tag}) : (!db.column<!storage.node_id>, !db.column<ui64>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<ui64>)
    %rank = db.get_node_properties(%m, "rank") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
    %three = db.constant(3 : i64)
    %above = db.gt %rank, %three : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
    %kept:2 = db.filter(%above, {%m, %tag2}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<ui64>) -> (!db.column<!storage.node_id>, !db.column<ui64>)
    %m2, %e3, %t3, %l, %tag3 = db.get_out_edges(%kept#0, {%kept#1}) : (!db.column<!storage.node_id>, !db.column<ui64>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<ui64>)
    db.count_subquery_yield %tag3, {}
  } : (!db.column<!storage.node_id>) -> !db.column<ui64>
  db.output(%count) names ["count"] : !db.column<ui64>
  return
}
)mlir";

}

// A body's ops run once per row the ops before them in the body leave: a hop in a subquery's body
// runs once per row the hop before it makes.
//
// The graph: 300 Source nodes, each TO one of 3 Key nodes. Key j HAS hub j. A hub has 20 LINK
// edges, each to a Mid node of its own, and a Mid node has 5 NEXT edges to 10 Leaf nodes.
class BodyHopRowCostTest : public TuringTest {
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

        const EdgeTypeID toType = metadata.getOrCreateEdgeType("TO");
        const EdgeTypeID hasType = metadata.getOrCreateEdgeType("HAS");
        const EdgeTypeID linkType = metadata.getOrCreateEdgeType("LINK");
        const EdgeTypeID nextType = metadata.getOrCreateEdgeType("NEXT");

        std::vector<NodeID> keys;
        std::vector<NodeID> hubs;
        std::vector<NodeID> leaves;
        addNodes(builder, labelSetOf("Key"), HUB_COUNT, keys);
        addNodes(builder, labelSetOf("Hub"), HUB_COUNT, hubs);
        addNodes(builder, labelSetOf("Leaf"), LEAF_COUNT, leaves);

        const LabelSet midLabelSet = labelSetOf("Mid");
        for (size_t hub = 0; hub < HUB_COUNT; hub++) {
            builder.addEdge(hasType, keys[hub], hubs[hub]);

            for (size_t link = 0; link < LINKS_PER_HUB; link++) {
                const NodeID mid = builder.addNode(midLabelSet);
                builder.addEdge(linkType, hubs[hub], mid);

                for (size_t next = 0; next < NEXTS_PER_MID; next++) {
                    builder.addEdge(nextType, mid, leaves[(link + next) % LEAF_COUNT]);
                }
            }
        }

        std::vector<NodeID> sources;
        addNodes(builder, labelSetOf("Source"), SOURCE_COUNT, sources);
        for (size_t source = 0; source < SOURCE_COUNT; source++) {
            builder.addEdge(toType, sources[source], keys[source % HUB_COUNT]);
        }

        const auto submitResult = change->access().submit(*_jobSystem);
        ASSERT_TRUE(submitResult);
    }

    static void addNodes(DataPartBuilder& builder, const LabelSet& labels, size_t count, std::vector<NodeID>& nodes) {
        for (size_t node = 0; node < count; node++) {
            nodes.push_back(builder.addNode(labels));
        }
    }

    void parse(const char* programText, mlir::OwningOpRef<mlir::ModuleOp>& module) {
        module = mlir::parseSourceString<mlir::ModuleOp>(programText, mlir::ParserConfig(&_mlirContext));
        ASSERT_TRUE(module);
    }

    // What estimateRowCost charges per row for the count of @param programText, the labels of the
    // scan it reads known
    double costOfCount(const char* programText) {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        const CardinalityEstimation estimation(reader.getView());
        const mlir::db::RowEstimator estimator(estimation, _costModel);

        mlir::OwningOpRef<mlir::ModuleOp> module;
        parse(programText, module);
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

    size_t countFactorsFormed(const char* programText) {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        const CardinalityEstimation estimation(reader.getView());
        const mlir::db::DBPassContext passContext {._estimation = &estimation};

        mlir::OwningOpRef<mlir::ModuleOp> module;
        parse(programText, module);
        if (!module) {
            return 0;
        }

        mlir::PassManager passManager(&_mlirContext);
        passManager.addPass(mlir::db::createFormDependentFactors(&passContext));
        EXPECT_TRUE(mlir::succeeded(passManager.run(*module)));
        EXPECT_TRUE(mlir::succeeded(mlir::verify(*module))) << print(*module);

        return countOps<mlir::db::DependentFactor>(*module);
    }

    static std::string print(mlir::ModuleOp module) {
        std::string text;
        llvm::raw_string_ostream stream(text);
        module.print(stream);
        return text;
    }

    static constexpr size_t SOURCE_COUNT = 300;
    static constexpr size_t HUB_COUNT = 3;
    static constexpr size_t LINKS_PER_HUB = 20;
    static constexpr size_t NEXTS_PER_MID = 5;
    static constexpr size_t LEAF_COUNT = 10;

    const mlir::db::CostModelSettings _costModel;
    std::unique_ptr<JobSystem> _jobSystem;
    std::unique_ptr<Graph> _graph;
    IRContext _mlirContext;
};

// The count itself, the first hop once, and the second hop for each of a hub's 20 edges
TEST_F(BodyHopRowCostTest, runsTheSecondHopOfABodyOncePerRowOfTheFirst) {
    const double storageRead = _costModel._storageReadRowCost;
    EXPECT_DOUBLE_EQ(costOfCount(hubCountProgram), 1.0 + storageRead + LINKS_PER_HUB * storageRead);
}

// The property read, the comparison and the filter run for each of the 20 rows, and the second
// hop for the third of them the range keeps
TEST_F(BodyHopRowCostTest, runsTheHopAfterAFilterOncePerRowItKeeps) {
    const double storageRead = _costModel._storageReadRowCost;
    const double rows = LINKS_PER_HUB;
    const double kept = rows * _costModel._rangeSelectivity;
    const double expected = 1.0 + storageRead + rows * (storageRead + 1.0 + 1.0) + kept * storageRead;
    EXPECT_DOUBLE_EQ(costOfCount(hubFilteredCountProgram), expected);
}

// A row whose key repeats saves the count's work and every row pays a lookup of 22. The count
// costs 21 with its second hop run once, and 211 with it run for each of the first hop's 20 rows.
TEST_F(BodyHopRowCostTest, formsAFactorWhoseCountRunsItsSecondHopPerRowOfItsFirst) {
    EXPECT_EQ(countFactorsFormed(countOverTwoHopsProgram), 1u);
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
