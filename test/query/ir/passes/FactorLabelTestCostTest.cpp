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

#include "DBCostModelSettings.h"
#include "DBDialect.h"
#include "DBOps.h"
#include "DBPasses.h"
#include "StorageDialect.h"

#include "IRTestOps.h"
#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

// MATCH (:Source)-[:TO]->(h:Hub)-[:LINK]->(x:Rare) RETURN x.name: 300 rows on 3 hubs. A hub has 6
// LINK edges, one to a Rare node: the hop tests the labels of 6 nodes to keep one.
const char* const labelMissProgram = R"mlir(
func.func @main() {
  %s = db.scan_nodes_by_label(["Source"]) : !db.column<!storage.node_id>
  %s1, %e0, %t0, %h = db.get_out_edges_by_type_and_label(%s, ["TO"], ["Hub"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %h1, %e1, %t1, %x = db.get_out_edges_by_type_and_label(%h, ["LINK"], ["Rare"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %name = db.get_node_properties(%x, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  db.output(%name) names ["name"] : !db.column<!storage.nullable<!storage.string>>
  return
}
)mlir";

// MATCH (:Source)-[:TO]->(h:Hub)-->(x:Rare) RETURN x.name: the hop names no type and tests the
// labels of the node each of the 6 edges reaches
const char* const labelOnlyProgram = R"mlir(
func.func @main() {
  %s = db.scan_nodes_by_label(["Source"]) : !db.column<!storage.node_id>
  %s1, %e0, %t0, %h = db.get_out_edges_by_type_and_label(%s, ["TO"], ["Hub"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %h1, %e1, %t1, %x = db.get_out_edges_by_label(%h, ["Rare"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %name = db.get_node_properties(%x, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  db.output(%name) names ["name"] : !db.column<!storage.nullable<!storage.string>>
  return
}
)mlir";

// MATCH (:Source)-[:TO_TYPED]->(h:TypedHub)-[:LINK]->(x:Rare) RETURN x.name: a typed hub has 5
// COMMON edges and one LINK edge, to a Rare node. The hop tests the type of 6 edges and the labels
// of one node.
const char* const typeMissProgram = R"mlir(
func.func @main() {
  %s = db.scan_nodes_by_label(["Source"]) : !db.column<!storage.node_id>
  %s1, %e0, %t0, %h = db.get_out_edges_by_type_and_label(%s, ["TO_TYPED"], ["TypedHub"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %h1, %e1, %t1, %x = db.get_out_edges_by_type_and_label(%h, ["LINK"], ["Rare"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %name = db.get_node_properties(%x, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  db.output(%name) names ["name"] : !db.column<!storage.nullable<!storage.string>>
  return
}
)mlir";

}

// form_dependent_factors prices an edge a hop reads and keeps no row of at skipped_edge_cost when
// it fails the hop's type, and at label_tested_edge_cost when the hop tests the labels of the
// node it reaches. A row whose key repeats saves the misses and the name read, 10, and every row
// pays a lookup, 22, and a gather.
//
// The graph: 300 Source nodes, each TO one of 3 Hub nodes and TO_TYPED one of 3 TypedHub nodes.
// A hub has 5 LINK edges to Leaf nodes and one to a Rare node. A typed hub has 5 COMMON edges to
// Leaf nodes and one LINK edge to a Rare node.
class FactorLabelTestCostTest : public TuringTest {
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
        const EdgeTypeID toTypedType = metadata.getOrCreateEdgeType("TO_TYPED");
        const EdgeTypeID linkType = metadata.getOrCreateEdgeType("LINK");
        const EdgeTypeID commonType = metadata.getOrCreateEdgeType("COMMON");

        std::vector<NodeID> hubs;
        std::vector<NodeID> typedHubs;
        std::vector<NodeID> rares;
        std::vector<NodeID> leaves;
        addNodes(builder, labelSetOf("Hub"), HUB_COUNT, hubs);
        addNodes(builder, labelSetOf("TypedHub"), HUB_COUNT, typedHubs);
        addNodes(builder, labelSetOf("Rare"), HUB_COUNT, rares);
        addNodes(builder, labelSetOf("Leaf"), LEAF_COUNT, leaves);

        for (size_t hub = 0; hub < HUB_COUNT; hub++) {
            builder.addEdge(linkType, hubs[hub], rares[hub]);
            builder.addEdge(linkType, typedHubs[hub], rares[hub]);

            for (size_t miss = 0; miss < MISSES_PER_HUB; miss++) {
                builder.addEdge(linkType, hubs[hub], leaves[miss]);
                builder.addEdge(commonType, typedHubs[hub], leaves[miss]);
            }
        }

        std::vector<NodeID> sources;
        addNodes(builder, labelSetOf("Source"), SOURCE_COUNT, sources);
        for (size_t source = 0; source < SOURCE_COUNT; source++) {
            builder.addEdge(toType, sources[source], hubs[source % HUB_COUNT]);
            builder.addEdge(toTypedType, sources[source], typedHubs[source % HUB_COUNT]);
        }

        const auto submitResult = change->access().submit(*_jobSystem);
        ASSERT_TRUE(submitResult);
    }

    static void addNodes(DataPartBuilder& builder, const LabelSet& labels, size_t count, std::vector<NodeID>& nodes) {
        for (size_t node = 0; node < count; node++) {
            nodes.push_back(builder.addNode(labels));
        }
    }

    size_t countFactorsFormed(const char* programText, const mlir::db::CostModelSettings& costModel) {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        const CardinalityEstimation estimation(reader.getView());
        const mlir::db::DBPassContext passContext {._estimation = &estimation, ._settings = {._costModel = costModel}};

        mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(programText, mlir::ParserConfig(&_mlirContext));
        EXPECT_TRUE(module);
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
    static constexpr size_t LEAF_COUNT = 5;
    static constexpr size_t MISSES_PER_HUB = 5;

    const mlir::db::CostModelSettings _costModel;
    std::unique_ptr<JobSystem> _jobSystem;
    std::unique_ptr<Graph> _graph;
    IRContext _mlirContext;
};

// 5 label misses at 4.8 save more than the lookup costs, where 5 at 1.2 would not
TEST_F(FactorLabelTestCostTest, formsAFactorWhoseHopFailsTheLabelTestOfMostNodes) {
    EXPECT_EQ(countFactorsFormed(labelMissProgram, _costModel), 1u);
}

TEST_F(FactorLabelTestCostTest, formsAFactorWhoseUntypedHopFailsTheLabelTestOfMostNodes) {
    EXPECT_EQ(countFactorsFormed(labelOnlyProgram, _costModel), 1u);
}

// 5 type misses at 1.2 save less than the lookup costs
TEST_F(FactorLabelTestCostTest, formsNoFactorWhoseHopFailsTheTypeTestOfMostEdges) {
    EXPECT_EQ(countFactorsFormed(typeMissProgram, _costModel), 0u);
}

TEST_F(FactorLabelTestCostTest, readsTheCostOfALabelTestedEdgeFromTheSettings) {
    mlir::db::CostModelSettings costModel;
    costModel._labelTestedEdgeCost = costModel._skippedEdgeCost;

    EXPECT_EQ(countFactorsFormed(labelMissProgram, costModel), 0u);
    EXPECT_EQ(countFactorsFormed(labelOnlyProgram, costModel), 0u);
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
