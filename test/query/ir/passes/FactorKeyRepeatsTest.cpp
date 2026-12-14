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

// 600 rows reach the hop back to the reactions, one per entity, and the graph holds 600
// entities: no entity can come twice
const char* const distinctKeysProgram = R"mlir(
func.func @main() {
  %c = db.scan_nodes_by_label(["Compartment"]) : !db.column<!storage.node_id>
  %c1, %e0, %t0, %x = db.get_out_edges_by_type_and_label(%c, ["HOLDS"], ["Entity"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %r, %e1, %t1, %x1 = db.get_in_edges_by_type_and_label(%x, ["INPUT"], ["Reaction"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %name = db.get_node_properties(%r, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  %kind = db.get_node_properties(%r, "kind") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  %size = db.get_node_properties(%r, "size") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %rank = db.get_node_properties(%r, "rank") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  db.output(%name, %kind, %size, %rank) names ["name", "kind", "size", "rank"] : !db.column<!storage.nullable<!storage.string>>, !db.column<!storage.nullable<!storage.string>>, !db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>
  return
}
)mlir";

// 200 rows reach the hop to the entities, one per reaction, on 4 compartments: each compartment
// comes 50 times, and holds 150 entities to read four properties of
const char* const repeatedKeysProgram = R"mlir(
func.func @main() {
  %r = db.scan_nodes_by_label(["Reaction"]) : !db.column<!storage.node_id>
  %r1, %e0, %t0, %c = db.get_out_edges_by_type_and_label(%r, ["IN"], ["Compartment"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %c1, %e1, %t1, %x = db.get_out_edges_by_type_and_label(%c, ["HOLDS"], ["Entity"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %name = db.get_node_properties(%x, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  %kind = db.get_node_properties(%x, "kind") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  %size = db.get_node_properties(%x, "size") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %rank = db.get_node_properties(%x, "rank") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  db.output(%name, %kind, %size, %rank) names ["name", "kind", "size", "rank"] : !db.column<!storage.nullable<!storage.string>>, !db.column<!storage.nullable<!storage.string>>, !db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>
  return
}
)mlir";

// 600 rows reach the hop to the compartment on 200 reactions, so two rows in three repeat a
// reaction. The hop makes one row of each and its body reads one property: less than the
// lookup every row would pay.
const char* const lightBodyProgram = R"mlir(
func.func @main() {
  %x = db.scan_nodes_by_label(["Entity"]) : !db.column<!storage.node_id>
  %r, %e0, %t0, %x1 = db.get_in_edges_by_type_and_label(%x, ["INPUT"], ["Reaction"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %r1, %e1, %t1, %c = db.get_out_edges_by_type_and_label(%r, ["IN"], ["Compartment"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %name = db.get_node_properties(%c, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  db.output(%name) names ["name"] : !db.column<!storage.nullable<!storage.string>>
  return
}
)mlir";

// The rows reaching the hop are the ends of a walk, which no count of the graph measures. Its
// body reads four properties of each entity.
const char* const uncountedRowsProgram = R"mlir(
func.func @main() {
  %n = db.scan_nodes() : !db.column<!storage.node_id>
  %seed, %c, %walked = db.explore_paths(%n, {}) forward hops 1 to 2 edge_types ["IN"] : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.path_ref>)
  %c1, %e1, %t1, %x = db.get_out_edges_by_type_and_label(%c, ["HOLDS"], ["Entity"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %name = db.get_node_properties(%x, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  %kind = db.get_node_properties(%x, "kind") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  %size = db.get_node_properties(%x, "size") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %rank = db.get_node_properties(%x, "rank") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  db.output(%name, %kind, %size, %rank) names ["name", "kind", "size", "rank"] : !db.column<!storage.nullable<!storage.string>>, !db.column<!storage.nullable<!storage.string>>, !db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>
  return
}
)mlir";

// The same walk, before a hop whose body reads one property
const char* const uncountedRowsLightBodyProgram = R"mlir(
func.func @main() {
  %n = db.scan_nodes() : !db.column<!storage.node_id>
  %seed, %c, %walked = db.explore_paths(%n, {}) forward hops 1 to 2 edge_types ["IN"] : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.path_ref>)
  %c1, %e1, %t1, %x = db.get_out_edges_by_type_and_label(%c, ["HOLDS"], ["Entity"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %name = db.get_node_properties(%x, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  db.output(%name) names ["name"] : !db.column<!storage.nullable<!storage.string>>
  return
}
)mlir";

}

// Whether form_dependent_factors forms a factor depends on the rows whose key repeats: it reads
// their share off the graph's counts where the rows come from a scan, and a row pays a lookup
// whether its key repeats or not. The graph holds 4 Compartment, 200 Reaction and 600 Entity
// nodes: each reaction is IN one compartment and has 3 INPUT entities of its own, and each
// compartment HOLDS 150 entities.
class FactorKeyRepeatsTest : public TuringTest {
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

        const LabelSet compartmentLabelSet = LabelSet::fromList({metadata.getOrCreateLabel("Compartment")});
        const LabelSet reactionLabelSet = LabelSet::fromList({metadata.getOrCreateLabel("Reaction")});
        const LabelSet entityLabelSet = LabelSet::fromList({metadata.getOrCreateLabel("Entity")});
        const EdgeTypeID inType = metadata.getOrCreateEdgeType("IN");
        const EdgeTypeID inputType = metadata.getOrCreateEdgeType("INPUT");
        const EdgeTypeID holdsType = metadata.getOrCreateEdgeType("HOLDS");

        std::vector<NodeID> compartments;
        for (size_t compartment = 0; compartment < COMPARTMENT_COUNT; compartment++) {
            compartments.push_back(builder.addNode(compartmentLabelSet));
        }

        size_t entityCount = 0;
        for (size_t reaction = 0; reaction < REACTION_COUNT; reaction++) {
            const NodeID reactionNode = builder.addNode(reactionLabelSet);
            builder.addEdge(inType, reactionNode, compartments[reaction % COMPARTMENT_COUNT]);

            for (size_t input = 0; input < INPUTS_PER_REACTION; input++) {
                const NodeID entityNode = builder.addNode(entityLabelSet);
                builder.addEdge(inputType, reactionNode, entityNode);
                builder.addEdge(holdsType, compartments[entityCount % COMPARTMENT_COUNT], entityNode);
                entityCount++;
            }
        }

        const auto submitResult = change->access().submit(*_jobSystem);
        ASSERT_TRUE(submitResult);
    }

    // The factors form_dependent_factors leaves in @param programText, counting on the graph
    size_t countFactorsFormed(const char* programText) {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        const CardinalityEstimation estimation(reader.getView());
        const mlir::db::DBPassContext passContext {._estimation = &estimation};

        mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(programText, mlir::ParserConfig(&_mlirContext));
        EXPECT_TRUE(module);
        if (!module) {
            return 0;
        }

        mlir::PassManager passManager(&_mlirContext);
        passManager.addPass(mlir::db::createFormDependentFactors(&passContext));
        EXPECT_TRUE(mlir::succeeded(passManager.run(*module)));
        EXPECT_TRUE(mlir::succeeded(mlir::verify(*module)));

        return countOps<mlir::db::DependentFactor>(*module);
    }

    static constexpr size_t COMPARTMENT_COUNT = 4;
    static constexpr size_t REACTION_COUNT = 200;
    static constexpr size_t INPUTS_PER_REACTION = 3;

    std::unique_ptr<JobSystem> _jobSystem;
    std::unique_ptr<Graph> _graph;
    IRContext _mlirContext;
};

TEST_F(FactorKeyRepeatsTest, formsNoFactorWhereTheCountsLeaveNoKeyToRepeat) {
    EXPECT_EQ(countFactorsFormed(distinctKeysProgram), 0u);
}

TEST_F(FactorKeyRepeatsTest, formsAFactorWhereTheRowsOutnumberTheirKeys) {
    EXPECT_EQ(countFactorsFormed(repeatedKeysProgram), 1u);
}

TEST_F(FactorKeyRepeatsTest, formsNoFactorWhoseBodySavesLessThanALookupOverRepeatedKeys) {
    EXPECT_EQ(countFactorsFormed(lightBodyProgram), 0u);
}

TEST_F(FactorKeyRepeatsTest, formsAFactorOverRowsNoCountMeasures) {
    EXPECT_EQ(countFactorsFormed(uncountedRowsProgram), 1u);
}

TEST_F(FactorKeyRepeatsTest, formsNoFactorOverRowsNoCountMeasuresWhoseBodySavesLessThanALookup) {
    EXPECT_EQ(countFactorsFormed(uncountedRowsLightBodyProgram), 0u);
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
