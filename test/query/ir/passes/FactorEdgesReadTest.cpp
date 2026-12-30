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

// MATCH (:Source)-[:TO]->(h:Hub)-[:RARE]->(x) RETURN x.name: 300 rows on 3 hubs, each of which
// reads 10,001 edges to find its one RARE edge
const char* const hubStartProgram = R"mlir(
func.func @main() {
  %s = db.scan_nodes_by_label(["Source"]) : !db.column<!storage.node_id>
  %s1, %e0, %t0, %h = db.get_out_edges_by_type_and_label(%s, ["TO"], ["Hub"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %h1, %e1, %t1, %x = db.get_out_edges_by_type(%h, ["RARE"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %name = db.get_node_properties(%x, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  db.output(%name) names ["name"] : !db.column<!storage.nullable<!storage.string>>
  return
}
)mlir";

// The same rows on 3 small hubs, which read 3 edges to find their RARE edge
const char* const smallHubStartProgram = R"mlir(
func.func @main() {
  %s = db.scan_nodes_by_label(["Source"]) : !db.column<!storage.node_id>
  %s1, %e0, %t0, %h = db.get_out_edges_by_type_and_label(%s, ["TO_SMALL"], ["Small"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %h1, %e1, %t1, %x = db.get_out_edges_by_type(%h, ["RARE"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %name = db.get_node_properties(%x, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  db.output(%name) names ["name"] : !db.column<!storage.nullable<!storage.string>>
  return
}
)mlir";

// MATCH (:Source)-[:VIA]->(k:Key)-[:HAS]->(h:Hub)-[:RARE]->(x) RETURN x.name: the factor starts at
// the key, whose one HAS edge it reads alone, and the hop after it reads a hub's 10,001 edges
const char* const hubInsideProgram = R"mlir(
func.func @main() {
  %s = db.scan_nodes_by_label(["Source"]) : !db.column<!storage.node_id>
  %s1, %e0, %t0, %k = db.get_out_edges_by_type_and_label(%s, ["VIA"], ["Key"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %k1, %e1, %t1, %h = db.get_out_edges_by_type_and_label(%k, ["HAS"], ["Hub"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %h1, %e2, %t2, %x = db.get_out_edges_by_type(%h, ["RARE"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %name = db.get_node_properties(%x, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  db.output(%name) names ["name"] : !db.column<!storage.nullable<!storage.string>>
  return
}
)mlir";

// MATCH (:Source)-[:TO]->(h:Hub)-->(x:Rare) RETURN x.name: the hop keeps its edges by the label
// of their other end, and a hub has one edge to a Rare node among its 10,001
const char* const hubLabelProgram = R"mlir(
func.func @main() {
  %s = db.scan_nodes_by_label(["Source"]) : !db.column<!storage.node_id>
  %s1, %e0, %t0, %h = db.get_out_edges_by_type_and_label(%s, ["TO"], ["Hub"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %h1, %e1, %t1, %x = db.get_out_edges_by_label(%h, ["Rare"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %name = db.get_node_properties(%x, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  db.output(%name) names ["name"] : !db.column<!storage.nullable<!storage.string>>
  return
}
)mlir";

}

// form_dependent_factors counts the work of a hop that reads more edges than it keeps: a typed
// or labelled hop reads every edge of the node it leaves, a factor reads them once per key.
//
// The graph: 300 Source nodes, each TO one of 3 Hub nodes, VIA one of 3 Key nodes and TO_SMALL
// one of 3 Small nodes. Key j HAS hub j. A hub has one RARE edge to a Rare node and 10,000
// COMMON edges to 100 Leaf nodes. A small hub has one RARE edge and 2 COMMON edges.
class FactorEdgesReadTest : public TuringTest {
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
        const EdgeTypeID viaType = metadata.getOrCreateEdgeType("VIA");
        const EdgeTypeID toSmallType = metadata.getOrCreateEdgeType("TO_SMALL");
        const EdgeTypeID hasType = metadata.getOrCreateEdgeType("HAS");
        const EdgeTypeID rareType = metadata.getOrCreateEdgeType("RARE");
        const EdgeTypeID commonType = metadata.getOrCreateEdgeType("COMMON");

        std::vector<NodeID> hubs;
        std::vector<NodeID> keys;
        std::vector<NodeID> smallHubs;
        std::vector<NodeID> rares;
        std::vector<NodeID> leaves;
        addNodes(builder, labelSetOf("Hub"), HUB_COUNT, hubs);
        addNodes(builder, labelSetOf("Key"), HUB_COUNT, keys);
        addNodes(builder, labelSetOf("Small"), HUB_COUNT, smallHubs);
        addNodes(builder, labelSetOf("Rare"), HUB_COUNT, rares);
        addNodes(builder, labelSetOf("Leaf"), LEAF_COUNT, leaves);

        for (size_t hub = 0; hub < HUB_COUNT; hub++) {
            builder.addEdge(hasType, keys[hub], hubs[hub]);

            builder.addEdge(rareType, hubs[hub], rares[hub]);
            for (size_t common = 0; common < COMMONS_PER_HUB; common++) {
                builder.addEdge(commonType, hubs[hub], leaves[common % LEAF_COUNT]);
            }

            builder.addEdge(rareType, smallHubs[hub], rares[hub]);
            for (size_t common = 0; common < COMMONS_PER_SMALL_HUB; common++) {
                builder.addEdge(commonType, smallHubs[hub], leaves[common % LEAF_COUNT]);
            }
        }

        std::vector<NodeID> sources;
        addNodes(builder, labelSetOf("Source"), SOURCE_COUNT, sources);
        for (size_t source = 0; source < SOURCE_COUNT; source++) {
            builder.addEdge(toType, sources[source], hubs[source % HUB_COUNT]);
            builder.addEdge(viaType, sources[source], keys[source % HUB_COUNT]);
            builder.addEdge(toSmallType, sources[source], smallHubs[source % HUB_COUNT]);
        }

        const auto submitResult = change->access().submit(*_jobSystem);
        ASSERT_TRUE(submitResult);
    }

    static void addNodes(DataPartBuilder& builder, const LabelSet& labels, size_t count, std::vector<NodeID>& nodes) {
        for (size_t node = 0; node < count; node++) {
            nodes.push_back(builder.addNode(labels));
        }
    }

    void formFactors(const char* programText, const mlir::db::CostModelSettings& costModel, mlir::OwningOpRef<mlir::ModuleOp>& module) {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        const CardinalityEstimation estimation(reader.getView());
        const mlir::db::DBPassContext passContext {._estimation = &estimation, ._settings = {._costModel = costModel}};

        module = mlir::parseSourceString<mlir::ModuleOp>(programText, mlir::ParserConfig(&_mlirContext));
        ASSERT_TRUE(module);

        mlir::PassManager passManager(&_mlirContext);
        passManager.addPass(mlir::db::createFormDependentFactors(&passContext));
        ASSERT_TRUE(mlir::succeeded(passManager.run(*module)));
        ASSERT_TRUE(mlir::succeeded(mlir::verify(*module))) << print(*module);
    }

    size_t countFactorsFormed(const char* programText, const mlir::db::CostModelSettings& costModel) {
        mlir::OwningOpRef<mlir::ModuleOp> module;
        formFactors(programText, costModel, module);
        return module ? countOps<mlir::db::DependentFactor>(*module) : 0;
    }

    static std::string print(mlir::ModuleOp module) {
        std::string text;
        llvm::raw_string_ostream stream(text);
        module.print(stream);
        return text;
    }

    static constexpr size_t SOURCE_COUNT = 300;
    static constexpr size_t HUB_COUNT = 3;
    static constexpr size_t LEAF_COUNT = 100;
    static constexpr size_t COMMONS_PER_HUB = 10000;
    static constexpr size_t COMMONS_PER_SMALL_HUB = 2;

    const mlir::db::CostModelSettings _costModel;
    std::unique_ptr<JobSystem> _jobSystem;
    std::unique_ptr<Graph> _graph;
    IRContext _mlirContext;
};

TEST_F(FactorEdgesReadTest, formsAFactorWhoseStartReadsManyEdgesToKeepFew) {
    EXPECT_EQ(countFactorsFormed(hubStartProgram, _costModel), 1u);
}

TEST_F(FactorEdgesReadTest, formsNoFactorWhoseStartReadsFewEdgesBesideThoseItKeeps) {
    EXPECT_EQ(countFactorsFormed(smallHubStartProgram, _costModel), 0u);
}

TEST_F(FactorEdgesReadTest, formsAFactorWhoseHopAfterTheStartReadsManyEdgesToKeepFew) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    formFactors(hubInsideProgram, _costModel, module);

    ASSERT_EQ(countOps<mlir::db::DependentFactor>(*module), 1u) << print(*module);

    const llvm::SmallVector<mlir::db::GetOutEdgesByType> rareHops = collect<mlir::db::GetOutEdgesByType>(*module);
    ASSERT_EQ(rareHops.size(), 1u);
    EXPECT_TRUE(rareHops.front()->getParentOfType<mlir::db::DependentFactor>()) << print(*module);
}

TEST_F(FactorEdgesReadTest, formsAFactorWhoseStartReadsManyEdgesToKeepThoseOfALabel) {
    EXPECT_EQ(countFactorsFormed(hubLabelProgram, _costModel), 1u);
}

TEST_F(FactorEdgesReadTest, readsTheCostOfASkippedEdgeFromTheSettings) {
    mlir::db::CostModelSettings costModel;
    costModel._skippedEdgeCost = 0;
    costModel._labelTestedEdgeCost = 0;

    EXPECT_EQ(countFactorsFormed(hubStartProgram, costModel), 0u);
    EXPECT_EQ(countFactorsFormed(hubInsideProgram, costModel), 0u);
    EXPECT_EQ(countFactorsFormed(hubLabelProgram, costModel), 0u);
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
