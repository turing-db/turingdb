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

// 500 rows reach the start, each from a node of @param label over the edge @param edgeType. A
// key's start makes 20 rows, each of which reads a property and computes two columns from it.
std::string lightBodyProgram(const std::string& edgeType, const std::string& label) {
    return R"mlir(
func.func @main() {
  %one = db.constant(1 : i64)
  %s = db.scan_nodes_by_label(["Source"]) : !db.column<!storage.node_id>
  %s1, %e0, %t0, %k = db.get_out_edges_by_type_and_label(%s, [")mlir" + edgeType + R"mlir("], [")mlir" + label + R"mlir("], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %k1, %e1, %t1, %item = db.get_out_edges_by_type(%k, ["HAS"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %a = db.get_node_properties(%item, "a") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %sum = db.add %a, %one : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.nullable<i64>>
  %big = db.gt %sum, %one : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  db.output(%sum, %big) names ["sum", "big"] : !db.column<!storage.nullable<i64>>, !db.column<!storage.bool>
  return
}
)mlir";
}

// The same rows, each row of the start reading five properties
std::string heavyBodyProgram(const std::string& edgeType, const std::string& label) {
    return R"mlir(
func.func @main() {
  %one = db.constant(1 : i64)
  %s = db.scan_nodes_by_label(["Source"]) : !db.column<!storage.node_id>
  %s1, %e0, %t0, %k = db.get_out_edges_by_type_and_label(%s, [")mlir" + edgeType + R"mlir("], [")mlir" + label + R"mlir("], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %k1, %e1, %t1, %item = db.get_out_edges_by_type(%k, ["HAS"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %a = db.get_node_properties(%item, "a") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %b = db.get_node_properties(%item, "b") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %c = db.get_node_properties(%item, "c") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %d = db.get_node_properties(%item, "d") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %e = db.get_node_properties(%item, "e") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %ab = db.add %a, %b : (!db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.nullable<i64>>
  %abc = db.add %ab, %c : (!db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.nullable<i64>>
  %abcd = db.add %abc, %d : (!db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.nullable<i64>>
  %sum = db.add %abcd, %e : (!db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.nullable<i64>>
  %big = db.gt %sum, %one : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  db.output(%sum, %big) names ["sum", "big"] : !db.column<!storage.nullable<i64>>, !db.column<!storage.bool>
  return
}
)mlir";
}

// Rows over Pair nodes, each of which comes twice. A row of the start reads a property and
// computes four columns from it, all four read after the factor.
const char* const fourColumnsProgram = R"mlir(
func.func @main() {
  %one = db.constant(1 : i64)
  %s = db.scan_nodes_by_label(["Source"]) : !db.column<!storage.node_id>
  %s1, %e0, %t0, %k = db.get_out_edges_by_type_and_label(%s, ["TO_PAIR"], ["Pair"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %k1, %e1, %t1, %item = db.get_out_edges_by_type(%k, ["HAS"], {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %a = db.get_node_properties(%item, "a") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %a1 = db.add %a, %one : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.nullable<i64>>
  %a2 = db.add %a1, %one : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.nullable<i64>>
  %a3 = db.add %a2, %one : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.nullable<i64>>
  %a4 = db.add %a3, %one : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.nullable<i64>>
  db.output(%a1, %a2, %a3, %a4) names ["a1", "a2", "a3", "a4"] : !db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>
  return
}
)mlir";

}

// form_dependent_factors weighs what a factor saves on the rows whose key repeats against what
// it costs on every row: the lookup and the gather of the rows the body yields. A key the table
// does not hold yet stores those rows, each looked up under its key and copied in.
//
// The graph: 500 Source nodes, each TO one of 400 Key nodes, TO_PAIR one of 250 Pair nodes and
// NEAR one of 40 Few nodes. Each Key, Pair and Few node has 20 HAS edges to 100 Item nodes.
class FactorStoreCostTest : public TuringTest {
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
        const EdgeTypeID toPairType = metadata.getOrCreateEdgeType("TO_PAIR");
        const EdgeTypeID nearType = metadata.getOrCreateEdgeType("NEAR");
        const EdgeTypeID hasType = metadata.getOrCreateEdgeType("HAS");

        std::vector<NodeID> items;
        std::vector<NodeID> keys;
        std::vector<NodeID> pairs;
        std::vector<NodeID> fews;
        addNodes(builder, labelSetOf("Item"), ITEM_COUNT, items);
        addKeyNodes(builder, labelSetOf("Key"), KEY_COUNT, hasType, items, keys);
        addKeyNodes(builder, labelSetOf("Pair"), PAIR_COUNT, hasType, items, pairs);
        addKeyNodes(builder, labelSetOf("Few"), FEW_COUNT, hasType, items, fews);

        std::vector<NodeID> sources;
        addNodes(builder, labelSetOf("Source"), SOURCE_COUNT, sources);
        for (size_t source = 0; source < SOURCE_COUNT; source++) {
            builder.addEdge(toType, sources[source], keys[source % KEY_COUNT]);
            builder.addEdge(toPairType, sources[source], pairs[source % PAIR_COUNT]);
            builder.addEdge(nearType, sources[source], fews[source % FEW_COUNT]);
        }

        const auto submitResult = change->access().submit(*_jobSystem);
        ASSERT_TRUE(submitResult);
    }

    static void addNodes(DataPartBuilder& builder, const LabelSet& labels, size_t count, std::vector<NodeID>& nodes) {
        for (size_t node = 0; node < count; node++) {
            nodes.push_back(builder.addNode(labels));
        }
    }

    // @param count nodes of @param labels, each with ITEMS_PER_KEY edges to @param items
    static void addKeyNodes(DataPartBuilder& builder,
                            const LabelSet& labels,
                            size_t count,
                            EdgeTypeID hasType,
                            const std::vector<NodeID>& items,
                            std::vector<NodeID>& keys) {
        addNodes(builder, labels, count, keys);
        for (size_t key = 0; key < count; key++) {
            for (size_t item = 0; item < ITEMS_PER_KEY; item++) {
                builder.addEdge(hasType, keys[key], items[(key * 7 + item) % items.size()]);
            }
        }
    }

    size_t countFactorsFormed(const std::string& programText) {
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

    static constexpr size_t SOURCE_COUNT = 500;
    static constexpr size_t KEY_COUNT = 400;
    static constexpr size_t PAIR_COUNT = 250;
    static constexpr size_t FEW_COUNT = 40;
    static constexpr size_t ITEM_COUNT = 100;
    static constexpr size_t ITEMS_PER_KEY = 20;

    std::unique_ptr<JobSystem> _jobSystem;
    std::unique_ptr<Graph> _graph;
    IRContext _mlirContext;
};

// One row in five repeats its key. The repeats save 12 per row of the start, while every row
// gathers back two columns, and each row of a new key is looked up and copied into the table.
TEST_F(FactorStoreCostTest, formsNoFactorWhereFewRowsRepeatTheirKey) {
    EXPECT_EQ(countFactorsFormed(lightBodyProgram("TO", "Key")), 0u);
}

// Every key comes twice. Gathering four columns back on every row leaves the factor ahead until
// the store of a new key's rows is counted: a lookup and four copies per row.
TEST_F(FactorStoreCostTest, formsNoFactorWhoseStoreOfEachNewKeyCostsMoreThanItsRepeatSaves) {
    EXPECT_EQ(countFactorsFormed(fourColumnsProgram), 0u);
}

// Five property reads per row of the start save less than four new keys in five cost to store
TEST_F(FactorStoreCostTest, formsNoFactorWhereFewRowsRepeatTheKeyOfAHeavyBody) {
    EXPECT_EQ(countFactorsFormed(heavyBodyProgram("TO", "Key")), 0u);
}

TEST_F(FactorStoreCostTest, formsAFactorWhereMostRowsRepeatTheirKey) {
    EXPECT_EQ(countFactorsFormed(lightBodyProgram("NEAR", "Few")), 1u);
}

TEST_F(FactorStoreCostTest, formsAFactorWhereHalfTheRowsRepeatTheKeyOfAHeavyBody) {
    EXPECT_EQ(countFactorsFormed(heavyBodyProgram("TO_PAIR", "Pair")), 1u);
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
