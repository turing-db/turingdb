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

#include "DBDialect.h"
#include "DBOps.h"
#include "DBPasses.h"
#include "StorageDialect.h"

#include "IRTestOps.h"
#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

// The rows reach the 2 keys from 200 sources, and the start hop reaches 10 X nodes of a key. An
// X node has 50 NEXT edges, while the graph has 0.29 per node. Taking in the hop after the start
// would store and gather 50 rows per X node.
const char* const startLabelsProgram = R"mlir(
func.func @main() {
  %s = db.scan_nodes_by_label(["Source"]) : !db.column<!storage.node_id>
  %s1, %e0, %t0, %k = db.get_out_edges_by_type_and_label(%s, ["TO"], ["Key"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %k1, %e1, %t1, %x = db.get_out_edges_by_type_and_label(%k, ["START"], ["X"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %score = db.get_node_properties(%x, "score") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %x1, %e2, %t2, %y, %score1 = db.get_out_edges_by_type(%x, ["NEXT"], {%score}) : (!db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>)
  db.output(%y, %score1) names ["y", "score"] : !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>
  return
}
)mlir";

// The start hop reaches Z nodes, which have no LINK edge, while the graph has 2.93 per node.
// Taking in the hop after the start gathers no row; leaving it outside gathers two columns.
const char* const fewEdgesProgram = R"mlir(
func.func @main() {
  %s = db.scan_nodes_by_label(["Source"]) : !db.column<!storage.node_id>
  %s1, %e0, %t0, %k = db.get_out_edges_by_type_and_label(%s, ["TO"], ["Key"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %k1, %e1, %t1, %z = db.get_out_edges_by_type_and_label(%k, ["OTHER"], ["Z"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %score = db.get_node_properties(%z, "score") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %z1, %e2, %t2, %y, %score1 = db.get_out_edges_by_type(%z, ["LINK"], {%score}) : (!db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>)
  db.output(%y) names ["y"] : !db.column<!storage.node_id>
  return
}
)mlir";

// The start hop names no label, and a label check after it keeps the X nodes: the hop after the
// filter reads the filter's column, which holds X nodes as the checked column does
const char* const labelCheckProgram = R"mlir(
func.func @main() {
  %s = db.scan_nodes_by_label(["Source"]) : !db.column<!storage.node_id>
  %s1, %e0, %t0, %k = db.get_out_edges_by_type_and_label(%s, ["TO"], ["Key"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %k1, %e1, %t1, %x = db.get_out_edges_by_type(%k, ["START"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %labels = db.get_node_label_set(%x) : (!db.column<!storage.node_id>) -> !db.column<!storage.labelset_id>
  %isX = db.check_label_constraint(%labels, ["X"]) : (!db.column<!storage.labelset_id>) -> !db.column<!storage.bool>
  %kept = db.filter(%isX, {%x}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>
  %score = db.get_node_properties(%kept, "score") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %x2, %e2, %t2, %y, %score1 = db.get_out_edges_by_type(%kept, ["NEXT"], {%score}) : (!db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>)
  db.output(%y, %score1) names ["y", "score"] : !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>
  return
}
)mlir";

// A hop from the start's own column of its key, which holds Key nodes as the key does: a key has
// 100 TO edges in, while the graph has 0.06 per node
const char* const keyColumnHopProgram = R"mlir(
func.func @main() {
  %s = db.scan_nodes_by_label(["Source"]) : !db.column<!storage.node_id>
  %s1, %e0, %t0, %k = db.get_out_edges_by_type_and_label(%s, ["TO"], ["Key"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %k1, %e1, %t1, %x = db.get_out_edges_by_type_and_label(%k, ["START"], ["X"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %score = db.get_node_properties(%x, "score") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %other, %e2, %t2, %k2, %score1 = db.get_in_edges_by_type(%k1, ["TO"], {%score}) : (!db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>)
  db.output(%other, %score1) names ["other", "score"] : !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>
  return
}
)mlir";

// The start hop reaches the 2 of the 20 W nodes that have STEP edges, 5 each: half a STEP edge
// per W node, and 5 per W node the start reaches
const char* const degreeLiftProgram = R"mlir(
func.func @main() {
  %s = db.scan_nodes_by_label(["Source"]) : !db.column<!storage.node_id>
  %s1, %e0, %t0, %k = db.get_out_edges_by_type_and_label(%s, ["TO"], ["Key"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %k1, %e1, %t1, %w = db.get_out_edges_by_type_and_label(%k, ["ENTER"], ["W"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %score = db.get_node_properties(%w, "score") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %w1, %e2, %t2, %y, %score1 = db.get_out_edges_by_type(%w, ["STEP"], {%score}) : (!db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>)
  db.output(%y, %score1) names ["y", "score"] : !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>
  return
}
)mlir";

}

// form_dependent_factors estimates the rows of each op of a chain with what the walk to it knows:
// the labels and the last hop of the nodes the start reached, and the labels a check adds.
//
// The graph: 200 Source nodes, each TO one of 2 Key nodes. A key has 10 START edges to X nodes,
// 10 OTHER edges to Z nodes and 10 ENTER edges to the 2 hot W nodes. Each of the 20 X nodes has
// 50 NEXT edges, the 20 Z nodes have none, and the 2 hot W nodes of 20 have 5 STEP edges each.
// 100 Busy nodes have 100 LINK edges each, and 3,000 Idle nodes have no edge.
class FactorWalkKnowledgeTest : public TuringTest {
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
        const EdgeTypeID startType = metadata.getOrCreateEdgeType("START");
        const EdgeTypeID otherType = metadata.getOrCreateEdgeType("OTHER");
        const EdgeTypeID enterType = metadata.getOrCreateEdgeType("ENTER");
        const EdgeTypeID nextType = metadata.getOrCreateEdgeType("NEXT");
        const EdgeTypeID stepType = metadata.getOrCreateEdgeType("STEP");
        const EdgeTypeID linkType = metadata.getOrCreateEdgeType("LINK");

        std::vector<NodeID> keys;
        std::vector<NodeID> ys;
        std::vector<NodeID> xs;
        std::vector<NodeID> zs;
        std::vector<NodeID> ws;
        addNodes(builder, labelSetOf("Key"), KEY_COUNT, keys);
        addNodes(builder, labelSetOf("Y"), Y_COUNT, ys);
        addNodes(builder, labelSetOf("X"), KEY_COUNT * X_PER_KEY, xs);
        addNodes(builder, labelSetOf("Z"), KEY_COUNT * Z_PER_KEY, zs);
        addNodes(builder, labelSetOf("W"), W_COUNT, ws);

        std::vector<NodeID> sources;
        addNodes(builder, labelSetOf("Source"), SOURCE_COUNT, sources);
        for (size_t source = 0; source < SOURCE_COUNT; source++) {
            builder.addEdge(toType, sources[source], keys[source % KEY_COUNT]);
        }

        for (size_t key = 0; key < KEY_COUNT; key++) {
            for (size_t x = 0; x < X_PER_KEY; x++) {
                builder.addEdge(startType, keys[key], xs[key * X_PER_KEY + x]);
            }

            for (size_t z = 0; z < Z_PER_KEY; z++) {
                builder.addEdge(otherType, keys[key], zs[key * Z_PER_KEY + z]);
            }

            for (size_t enter = 0; enter < ENTERS_PER_KEY; enter++) {
                builder.addEdge(enterType, keys[key], ws[enter % HOT_W_COUNT]);
            }
        }

        for (const NodeID x : xs) {
            for (size_t y = 0; y < NEXTS_PER_X; y++) {
                builder.addEdge(nextType, x, ys[y % Y_COUNT]);
            }
        }

        for (size_t w = 0; w < HOT_W_COUNT; w++) {
            for (size_t step = 0; step < STEPS_PER_HOT_W; step++) {
                builder.addEdge(stepType, ws[w], ys[step]);
            }
        }

        std::vector<NodeID> busy;
        addNodes(builder, labelSetOf("Busy"), BUSY_COUNT, busy);
        for (const NodeID node : busy) {
            for (size_t link = 0; link < LINKS_PER_BUSY; link++) {
                builder.addEdge(linkType, node, ys[link % Y_COUNT]);
            }
        }

        std::vector<NodeID> idle;
        addNodes(builder, labelSetOf("Idle"), IDLE_COUNT, idle);

        const auto submitResult = change->access().submit(*_jobSystem);
        ASSERT_TRUE(submitResult);
    }

    static void addNodes(DataPartBuilder& builder, const LabelSet& labels, size_t count, std::vector<NodeID>& nodes) {
        for (size_t node = 0; node < count; node++) {
            nodes.push_back(builder.addNode(labels));
        }
    }

    void formFactors(const char* programText, mlir::OwningOpRef<mlir::ModuleOp>& module) {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        const CardinalityEstimation estimation(reader.getView());
        const mlir::db::DBPassContext passContext {._estimation = &estimation};

        module = mlir::parseSourceString<mlir::ModuleOp>(programText, mlir::ParserConfig(&_mlirContext));
        ASSERT_TRUE(module);

        mlir::PassManager passManager(&_mlirContext);
        passManager.addPass(mlir::db::createFormDependentFactors(&passContext));
        ASSERT_TRUE(mlir::succeeded(passManager.run(*module)));
        ASSERT_TRUE(mlir::succeeded(mlir::verify(*module))) << print(*module);
    }

    static std::string print(mlir::ModuleOp module) {
        std::string text;
        llvm::raw_string_ostream stream(text);
        module.print(stream);
        return text;
    }

    template <typename OpType>
    static size_t countInFactors(mlir::ModuleOp module) {
        size_t count = 0;
        module.walk([&count](OpType op) {
            if (op->template getParentOfType<mlir::db::DependentFactor>()) {
                count++;
            }
        });
        return count;
    }

    template <typename OpType>
    static size_t countOutsideFactors(mlir::ModuleOp module) {
        return countOps<OpType>(module) - countInFactors<OpType>(module);
    }

    static constexpr size_t SOURCE_COUNT = 200;
    static constexpr size_t KEY_COUNT = 2;
    static constexpr size_t X_PER_KEY = 10;
    static constexpr size_t Z_PER_KEY = 10;
    static constexpr size_t ENTERS_PER_KEY = 10;
    static constexpr size_t Y_COUNT = 50;
    static constexpr size_t NEXTS_PER_X = 50;
    static constexpr size_t W_COUNT = 20;
    static constexpr size_t HOT_W_COUNT = 2;
    static constexpr size_t STEPS_PER_HOT_W = 5;
    static constexpr size_t BUSY_COUNT = 100;
    static constexpr size_t LINKS_PER_BUSY = 100;
    static constexpr size_t IDLE_COUNT = 3000;

    std::unique_ptr<JobSystem> _jobSystem;
    std::unique_ptr<Graph> _graph;
    IRContext _mlirContext;
};

TEST_F(FactorWalkKnowledgeTest, readsTheLabelsTheStartReachedAtTheNextHop) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    formFactors(startLabelsProgram, module);

    ASSERT_EQ(countOps<mlir::db::DependentFactor>(*module), 1u) << print(*module);
    EXPECT_EQ(countInFactors<mlir::db::GetNodeProperties>(*module), 1u) << print(*module);
    EXPECT_EQ(countInFactors<mlir::db::GetOutEdgesByType>(*module), 0u) << print(*module);
    EXPECT_EQ(countOutsideFactors<mlir::db::GetOutEdgesByType>(*module), 1u);
}

TEST_F(FactorWalkKnowledgeTest, takesInAHopFromNodesWithFewerEdgesThanTheGraphHas) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    formFactors(fewEdgesProgram, module);

    ASSERT_EQ(countOps<mlir::db::DependentFactor>(*module), 1u) << print(*module);
    EXPECT_EQ(countInFactors<mlir::db::GetOutEdgesByType>(*module), 1u) << print(*module);
    EXPECT_EQ(countOutsideFactors<mlir::db::GetOutEdgesByType>(*module), 0u);
}

TEST_F(FactorWalkKnowledgeTest, readsTheLabelsACheckHandsOnThroughItsFilter) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    formFactors(labelCheckProgram, module);

    ASSERT_EQ(countOps<mlir::db::DependentFactor>(*module), 1u) << print(*module);
    EXPECT_EQ(countInFactors<mlir::db::FilterOp>(*module), 1u) << print(*module);
    EXPECT_EQ(countInFactors<mlir::db::GetOutEdgesByType>(*module), 1u) << print(*module);
    EXPECT_EQ(countOutsideFactors<mlir::db::GetOutEdgesByType>(*module), 1u);
}

TEST_F(FactorWalkKnowledgeTest, readsTheLabelsOfTheKeyAtAHopFromTheStartsColumnOfIt) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    formFactors(keyColumnHopProgram, module);

    ASSERT_EQ(countOps<mlir::db::DependentFactor>(*module), 1u) << print(*module);
    EXPECT_EQ(countInFactors<mlir::db::GetNodeProperties>(*module), 1u) << print(*module);
    EXPECT_EQ(countInFactors<mlir::db::GetInEdgesByType>(*module), 0u) << print(*module);
    EXPECT_EQ(countOutsideFactors<mlir::db::GetInEdgesByType>(*module), 1u);
}

TEST_F(FactorWalkKnowledgeTest, liftsTheNextHopByTheEdgesOfTheNodesTheStartReached) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    formFactors(degreeLiftProgram, module);

    ASSERT_EQ(countOps<mlir::db::DependentFactor>(*module), 1u) << print(*module);
    EXPECT_EQ(countInFactors<mlir::db::GetOutEdgesByType>(*module), 0u) << print(*module);
    EXPECT_EQ(countOutsideFactors<mlir::db::GetOutEdgesByType>(*module), 1u);
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
