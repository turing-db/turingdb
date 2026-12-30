#include <gtest/gtest.h>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/Diagnostics.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/IR/OwningOpRef.h"
#include "mlir/IR/Verifier.h"
#include "mlir/Parser/Parser.h"
#include "mlir/Pass/PassManager.h"

#include "DBDialect.h"
#include "DBOps.h"
#include "DBPasses.h"
#include "IRContext.h"
#include "StorageDialect.h"

#include "IRTestOps.h"

using namespace turing::test;


class PushDownFilterTest : public ::testing::Test {
protected:
    PushDownFilterTest() {
        _context.getOrLoadDialect<mlir::func::FuncDialect>();
        _context.getOrLoadDialect<mlir::storage::Storage>();
        _context.getOrLoadDialect<mlir::db::DB>();
    }

    mlir::OwningOpRef<mlir::ModuleOp> parse(const char* programText) {
        return mlir::parseSourceString<mlir::ModuleOp>(programText, mlir::ParserConfig(&_context));
    }

    // Runs the pushdown pass over the module and reports whether it succeeded.
    bool runPushDown(mlir::ModuleOp module) {
        mlir::PassManager passManager(&_context);
        passManager.addPass(mlir::db::createPushDownFilters());

        return mlir::succeeded(passManager.run(module));
    }

    db::IRContext _context;
};

// MATCH (a)-->(b)-->(c) WHERE a.age > 30 RETURN a, b, c
const char* const twoHopRootPredicate = R"mlir(
func.func @main() {
  %a = db.scan_nodes() : !db.column<!storage.node_id>
  %s1, %e1, %et1, %t1 = db.get_out_edges(%a, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %s2, %e2, %et2, %t2, %ac = db.get_out_edges(%t1, {%s1}) : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)
  %age = db.get_node_properties(%ac, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %lim = db.constant(30 : i64)
  %mask = db.gt %age, %lim : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  %af, %bf, %cf = db.filter(%mask, {%ac, %s2, %t2}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%af, %bf, %cf) : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

TEST_F(PushDownFilterTest, sinksRootPredicatePastHops) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(twoHopRootPredicate);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPushDown(*module));
    ASSERT_TRUE(mlir::succeeded(mlir::verify(*module)));

    llvm::SmallVector<mlir::db::FilterOp> filters = collect<mlir::db::FilterOp>(*module);
    ASSERT_EQ(filters.size(), 1u);
    mlir::db::FilterOp filter = filters.front();

    llvm::SmallVector<mlir::db::GetOutEdges> hops = collect<mlir::db::GetOutEdges>(*module);
    ASSERT_EQ(hops.size(), 2u);
    mlir::db::GetOutEdges firstHop = hops.front();

    // The filter now precedes both hops.
    EXPECT_TRUE(filter.getOperation()->isBeforeInBlock(firstHop.getOperation()));

    // The filter carries the single scanned column, and the first hop consumes the
    // filtered result rather than the raw scan.
    ASSERT_EQ(filter.getColumnsToFilter().size(), 1u);
    EXPECT_TRUE(mlir::isa<mlir::db::ScanNodes>(filter.getColumnsToFilter().front().getDefiningOp()));
    EXPECT_EQ(firstHop.getInputNodes().getDefiningOp(), filter.getOperation());

    // The mask reads the property off the scanned column, not a hop output.
    llvm::SmallVector<mlir::db::GetNodeProperties> reads = collect<mlir::db::GetNodeProperties>(*module);
    ASSERT_EQ(reads.size(), 1u);
    mlir::db::GetNodeProperties read = reads.front();
    EXPECT_TRUE(mlir::isa<mlir::db::ScanNodes>(read.getInputNodes().getDefiningOp()));
}

// A walk whose end an equality filter holds to its seed - what breaking a cycle in the
// pattern leaves behind - with the predicate written over the end
const char* const equatedEndPredicate = R"mlir(
func.func @main() {
  %a = db.scan_nodes() : !db.column<!storage.node_id>
  %s, %e, %et, %t = db.get_out_edges(%a, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %same = db.eq %t, %s : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> !db.column<!storage.bool>
  %tj, %sj = db.filter(%same, {%t, %s}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  %age = db.get_node_properties(%tj, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %lim = db.constant(30 : i64)
  %mask = db.gt %age, %lim : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  %tf, %sf = db.filter(%mask, {%tj, %sj}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%tf, %sf) : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

// The end of the walk is born at the hop, so a predicate on it sinks no further than the hop
// on its own. The equality holds it to the seed on every row that survives, and the seed is
// the scan, so the predicate is the scan's to apply.
TEST_F(PushDownFilterTest, sinksAPredicateToTheColumnAnEqualityHoldsItTo) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(equatedEndPredicate);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPushDown(*module));
    ASSERT_TRUE(mlir::succeeded(mlir::verify(*module)));

    llvm::SmallVector<mlir::db::GetOutEdges> hops = collect<mlir::db::GetOutEdges>(*module);
    ASSERT_EQ(hops.size(), 1u);

    llvm::SmallVector<mlir::db::GetNodeProperties> reads = collect<mlir::db::GetNodeProperties>(*module);
    ASSERT_EQ(reads.size(), 1u);
    EXPECT_TRUE(mlir::isa<mlir::db::ScanNodes>(reads.front().getInputNodes().getDefiningOp()));

    // The hop walks the nodes the predicate kept rather than every node of the graph
    EXPECT_TRUE(mlir::isa<mlir::db::FilterOp>(hops.front().getInputNodes().getDefiningOp()));
}

// The end of the second hop is held to that hop's seed, and that seed to the column carried
// off the scan: a chain of two equalities, neither of which reaches the scan on its own
const char* const chainedEqualityPredicate = R"mlir(
func.func @main() {
  %a = db.scan_nodes() : !db.column<!storage.node_id>
  %s, %e, %et, %t = db.get_out_edges(%a, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %s2, %e2, %et2, %t2, %sc = db.get_out_edges(%t, {%s}) : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)
  %sameEnd = db.eq %t2, %s2 : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> !db.column<!storage.bool>
  %j1, %j2, %j3 = db.filter(%sameEnd, {%t2, %s2, %sc}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)
  %sameSeed = db.eq %j2, %j3 : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> !db.column<!storage.bool>
  %k1, %k2, %k3 = db.filter(%sameSeed, {%j1, %j2, %j3}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)
  %age = db.get_node_properties(%k1, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %lim = db.constant(30 : i64)
  %mask = db.gt %age, %lim : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  %f1, %f2, %f3 = db.filter(%mask, {%k1, %k2, %k3}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%f1, %f2, %f3) : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

// Neither equality holds the predicate's column to the scan by itself; together they do
TEST_F(PushDownFilterTest, followsAChainOfEqualitiesToTheScan) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(chainedEqualityPredicate);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPushDown(*module));
    ASSERT_TRUE(mlir::succeeded(mlir::verify(*module)));

    llvm::SmallVector<mlir::db::GetNodeProperties> reads = collect<mlir::db::GetNodeProperties>(*module);
    ASSERT_EQ(reads.size(), 1u);
    EXPECT_TRUE(mlir::isa<mlir::db::ScanNodes>(reads.front().getInputNodes().getDefiningOp()));
}

// The equality shares its filter with another predicate, so the mask is a conjunction
const char* const conjoinedEqualityPredicate = R"mlir(
func.func @main() {
  %a = db.scan_nodes() : !db.column<!storage.node_id>
  %s, %e, %et, %t = db.get_out_edges(%a, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %same = db.eq %t, %s : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> !db.column<!storage.bool>
  %rank = db.get_node_properties(%s, "rank") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %zero = db.constant(0 : i64)
  %positive = db.gt %rank, %zero : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  %both = db.and %same, %positive : (!db.column<!storage.bool>, !db.column<!storage.bool>) -> !db.column<!storage.bool>
  %tj, %sj = db.filter(%both, {%t, %s}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  %age = db.get_node_properties(%tj, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %lim = db.constant(30 : i64)
  %mask = db.gt %age, %lim : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  %tf, %sf = db.filter(%mask, {%tj, %sj}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%tf, %sf) : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

TEST_F(PushDownFilterTest, readsAnEqualityOutOfAConjunction) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(conjoinedEqualityPredicate);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPushDown(*module));
    ASSERT_TRUE(mlir::succeeded(mlir::verify(*module)));

    llvm::SmallVector<mlir::db::GetNodeProperties> reads = collect<mlir::db::GetNodeProperties>(*module);
    for (mlir::db::GetNodeProperties read : reads) {
        if (read.getProperty() == "age") {
            EXPECT_TRUE(mlir::isa<mlir::db::ScanNodes>(read.getInputNodes().getDefiningOp()));
        }
    }
}

// MATCH (a) WHERE a.age > 30 RETURN a
const char* const rootOnlyPredicate = R"mlir(
func.func @main() {
  %a = db.scan_nodes() : !db.column<!storage.node_id>
  %age = db.get_node_properties(%a, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %lim = db.constant(30 : i64)
  %mask = db.gt %age, %lim : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  %af = db.filter(%mask, {%a}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>
  db.output(%af) : !db.column<!storage.node_id>
  return
}
)mlir";

TEST_F(PushDownFilterTest, leavesRootAdjacentPredicateAlone) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(rootOnlyPredicate);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPushDown(*module));
    ASSERT_TRUE(mlir::succeeded(mlir::verify(*module)));

    // Still exactly one filter - the pass did not clone it.
    const llvm::SmallVector<mlir::db::FilterOp> filters = collect<mlir::db::FilterOp>(*module);
    EXPECT_EQ(filters.size(), 1u);

    const llvm::SmallVector<mlir::db::GetNodeProperties> reads = collect<mlir::db::GetNodeProperties>(*module);
    EXPECT_EQ(reads.size(), 1u);
}

// MATCH (a {age: 32, score: 5})-->(b) RETURN a, b
const char* const twoRootPredicatesStack = R"mlir(
func.func @main() {
  %a = db.scan_nodes() : !db.column<!storage.node_id>
  %s1, %e1, %et1, %t1 = db.get_out_edges(%a, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %age = db.get_node_properties(%s1, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %c32 = db.constant(32 : i64)
  %m1 = db.eq %age, %c32 : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  %a1, %b1 = db.filter(%m1, {%s1, %t1}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  %score = db.get_node_properties(%a1, "score") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %c5 = db.constant(5 : i64)
  %m2 = db.eq %score, %c5 : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  %a2, %b2 = db.filter(%m2, {%a1, %b1}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%a2, %b2) : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

TEST_F(PushDownFilterTest, stacksTwoRootPredicatesBeforeHop) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(twoRootPredicatesStack);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPushDown(*module));
    ASSERT_TRUE(mlir::succeeded(mlir::verify(*module)));

    llvm::SmallVector<mlir::db::FilterOp> filters = collect<mlir::db::FilterOp>(*module);
    ASSERT_EQ(filters.size(), 2u);

    llvm::SmallVector<mlir::db::GetOutEdges> hops = collect<mlir::db::GetOutEdges>(*module);
    ASSERT_EQ(hops.size(), 1u);
    mlir::db::GetOutEdges hop = hops.front();

    // Both filters precede the hop, and each carries a single column.
    for (mlir::db::FilterOp filter : filters) {
        EXPECT_TRUE(filter.getOperation()->isBeforeInBlock(hop.getOperation()));
        EXPECT_EQ(filter.getColumnsToFilter().size(), 1u);
    }

    // The hop consumes a filter's output: the two are stacked scan -> filter -> filter -> hop.
    EXPECT_TRUE(mlir::isa<mlir::db::FilterOp>(hop.getInputNodes().getDefiningOp()));
}

// MATCH (a)-[e]->(b) WHERE e.duration > 10 RETURN a
const char* const edgePredicate = R"mlir(
func.func @main() {
  %a = db.scan_nodes() : !db.column<!storage.node_id>
  %s1, %e1, %et1, %t1 = db.get_out_edges(%a, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %dur = db.get_edge_properties(%e1, "duration") : (!db.column<!storage.edge_id>) -> !db.column<!storage.nullable<i64>>
  %lim = db.constant(10 : i64)
  %mask = db.gt %dur, %lim : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  %sf, %tf = db.filter(%mask, {%s1, %t1}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%sf, %tf) : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

TEST_F(PushDownFilterTest, leavesEdgePredicateAlone) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(edgePredicate);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPushDown(*module));
    ASSERT_TRUE(mlir::succeeded(mlir::verify(*module)));

    llvm::SmallVector<mlir::db::FilterOp> filters = collect<mlir::db::FilterOp>(*module);
    ASSERT_EQ(filters.size(), 1u);

    // The filter still sits after the hop.
    llvm::SmallVector<mlir::db::GetOutEdges> hops = collect<mlir::db::GetOutEdges>(*module);
    ASSERT_EQ(hops.size(), 1u);
    EXPECT_TRUE(hops.front().getOperation()->isBeforeInBlock(filters.front().getOperation()));
}

// MATCH (n), (m) WHERE n.age = 32 RETURN n, m
const char* const crossProductFactorPredicate = R"mlir(
func.func @main() {
  %0:2 = db.cross_product factor {
    %n = db.scan_nodes() : !db.column<!storage.node_id>
    db.yield %n : !db.column<!storage.node_id>
  } factor {
    %m = db.scan_nodes() : !db.column<!storage.node_id>
    db.yield %m : !db.column<!storage.node_id>
  }
  %age = db.get_node_properties(%0#0, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %c32 = db.constant(32 : i64)
  %mask = db.eq %age, %c32 : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  %nf, %mf = db.filter(%mask, {%0#0, %0#1}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%nf, %mf) : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

TEST_F(PushDownFilterTest, sinksPredicateIntoCrossProductFactor) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(crossProductFactorPredicate);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPushDown(*module));
    ASSERT_TRUE(mlir::succeeded(mlir::verify(*module)));

    llvm::SmallVector<mlir::db::FilterOp> filters = collect<mlir::db::FilterOp>(*module);
    ASSERT_EQ(filters.size(), 1u);
    mlir::db::FilterOp filter = filters.front();

    // The filter now lives inside a cross_product factor, not at the top level.
    mlir::db::CrossProduct product = filter.getOperation()->getParentOfType<mlir::db::CrossProduct>();
    ASSERT_TRUE(product);

    // It carries the single scanned column of that factor.
    ASSERT_EQ(filter.getColumnsToFilter().size(), 1u);
    EXPECT_TRUE(mlir::isa<mlir::db::ScanNodes>(filter.getColumnsToFilter().front().getDefiningOp()));

    // The factor now yields the filtered column, so the product crosses filtered n.
    mlir::db::Yield leftYield = mlir::cast<mlir::db::Yield>(product.getLeftFactor().front().getTerminator());
    ASSERT_EQ(leftYield.getColumns().size(), 1u);
    EXPECT_EQ(leftYield.getColumns().front().getDefiningOp(), filter.getOperation());

    // The mask reads the property off the scanned column, not the product result.
    llvm::SmallVector<mlir::db::GetNodeProperties> reads = collect<mlir::db::GetNodeProperties>(*module);
    ASSERT_EQ(reads.size(), 1u);
    EXPECT_TRUE(mlir::isa<mlir::db::ScanNodes>(reads.front().getInputNodes().getDefiningOp()));
}

// MATCH (n {name: 'Remy'}), (m) RETURN n, m
const char* const hoistedConstantInFactorPredicate = R"mlir(
func.func @main() {
  %c = db.constant("Remy" : !storage.string)
  %0:2 = db.cross_product factor {
    %n = db.scan_nodes() : !db.column<!storage.node_id>
    %name = db.get_node_properties(%n, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
    %mask = db.eq %name, %c : (!db.column<!storage.nullable<!storage.string>>, !db.column<!storage.string>) -> !db.column<!storage.bool>
    %nf = db.filter(%mask, {%n}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>
    db.yield %nf : !db.column<!storage.node_id>
  } factor {
    %m = db.scan_nodes() : !db.column<!storage.node_id>
    db.yield %m : !db.column<!storage.node_id>
  }
  db.output(%0#0, %0#1) : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

TEST_F(PushDownFilterTest, gathersMaskConeSpanningBlocks) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(hoistedConstantInFactorPredicate);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPushDown(*module));
    ASSERT_TRUE(mlir::succeeded(mlir::verify(*module)));

    llvm::SmallVector<mlir::db::FilterOp> filters = collect<mlir::db::FilterOp>(*module);
    ASSERT_EQ(filters.size(), 1u);
    mlir::db::FilterOp filter = filters.front();

    mlir::db::CrossProduct product = filter.getOperation()->getParentOfType<mlir::db::CrossProduct>();
    ASSERT_TRUE(product);

    ASSERT_EQ(filter.getColumnsToFilter().size(), 1u);
    EXPECT_TRUE(mlir::isa<mlir::db::ScanNodes>(filter.getColumnsToFilter().front().getDefiningOp()));
}

// MATCH (a)<--(n)-->(m) WHERE n.age = 32 RETURN a, n, m
const char* const inEdgeNeighbourPredicate = R"mlir(
func.func @main() {
  %a = db.scan_nodes() : !db.column<!storage.node_id>
  %s1, %e1, %et1, %t1 = db.get_in_edges(%a, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %s2, %e2, %et2, %t2, %ac = db.get_out_edges(%s1, {%t1}) : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)
  %age = db.get_node_properties(%s2, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %k = db.constant(32 : i64)
  %mask = db.eq %age, %k : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  %nf, %mf, %af = db.filter(%mask, {%s2, %t2, %ac}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%af, %nf, %mf) names ["a", "n", "m"] : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

TEST_F(PushDownFilterTest, sinksNeighbourPredicateToBindingHop) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(inEdgeNeighbourPredicate);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPushDown(*module));
    ASSERT_TRUE(mlir::succeeded(mlir::verify(*module)));

    llvm::SmallVector<mlir::db::FilterOp> filters = collect<mlir::db::FilterOp>(*module);
    ASSERT_EQ(filters.size(), 1u);
    mlir::db::FilterOp filter = filters.front();

    llvm::SmallVector<mlir::db::GetInEdges> inHops = collect<mlir::db::GetInEdges>(*module);
    ASSERT_EQ(inHops.size(), 1u);
    llvm::SmallVector<mlir::db::GetOutEdges> outHops = collect<mlir::db::GetOutEdges>(*module);
    ASSERT_EQ(outHops.size(), 1u);
    mlir::db::GetInEdges inHop = inHops.front();
    mlir::db::GetOutEdges outHop = outHops.front();

    EXPECT_TRUE(inHop.getOperation()->isBeforeInBlock(filter.getOperation()));
    EXPECT_TRUE(filter.getOperation()->isBeforeInBlock(outHop.getOperation()));

    EXPECT_EQ(filter.getColumnsToFilter().size(), 2u);
    EXPECT_EQ(outHop.getInputNodes().getDefiningOp(), filter.getOperation());

    llvm::SmallVector<mlir::db::GetNodeProperties> reads = collect<mlir::db::GetNodeProperties>(*module);
    ASSERT_EQ(reads.size(), 1u);
    EXPECT_EQ(reads.front().getInputNodes().getDefiningOp(), inHop.getOperation());
}

// MATCH (a)-->(b)-->(c) WHERE a.age = pow(2, 5) RETURN a, b, c
const char* const powConstantPredicate = R"mlir(
func.func @main() {
  %a = db.scan_nodes() : !db.column<!storage.node_id>
  %s1, %e1, %et1, %t1 = db.get_out_edges(%a, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %s2, %e2, %et2, %t2, %ac = db.get_out_edges(%t1, {%s1}) : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)
  %age = db.get_node_properties(%ac, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %base = db.constant(2 : i64)
  %exp = db.constant(5 : i64)
  %pow = db.pow %base, %exp : (!db.column<i64>, !db.column<i64>) -> !db.column<f64>
  %mask = db.eq %age, %pow : (!db.column<!storage.nullable<i64>>, !db.column<f64>) -> !db.column<!storage.bool>
  %af, %bf, %cf = db.filter(%mask, {%ac, %s2, %t2}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%af, %bf, %cf) : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

TEST_F(PushDownFilterTest, sinksRootPredicateWithConstantPowExpression) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(powConstantPredicate);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPushDown(*module));
    ASSERT_TRUE(mlir::succeeded(mlir::verify(*module)));

    llvm::SmallVector<mlir::db::FilterOp> filters = collect<mlir::db::FilterOp>(*module);
    ASSERT_EQ(filters.size(), 1u);
    mlir::db::FilterOp filter = filters.front();

    llvm::SmallVector<mlir::db::GetOutEdges> hops = collect<mlir::db::GetOutEdges>(*module);
    ASSERT_EQ(hops.size(), 2u);
    mlir::db::GetOutEdges firstHop = hops.front();

    // The whole mask cone - the pow of two constants included - sinks ahead of both hops.
    EXPECT_TRUE(filter.getOperation()->isBeforeInBlock(firstHop.getOperation()));
    EXPECT_EQ(firstHop.getInputNodes().getDefiningOp(), filter.getOperation());

    llvm::SmallVector<mlir::db::PowOp> pows = collect<mlir::db::PowOp>(*module);
    ASSERT_EQ(pows.size(), 1u);
    EXPECT_TRUE(pows.front().getOperation()->isBeforeInBlock(firstHop.getOperation()));

    llvm::SmallVector<mlir::db::ConstantOp> constants = collect<mlir::db::ConstantOp>(*module);
    ASSERT_EQ(constants.size(), 2u);
    for (mlir::db::ConstantOp constant : constants) {
        EXPECT_TRUE(constant.getOperation()->isBeforeInBlock(firstHop.getOperation()));
    }

    // The mask still reads age off the scanned column, with pow feeding the equality.
    llvm::SmallVector<mlir::db::GetNodeProperties> reads = collect<mlir::db::GetNodeProperties>(*module);
    ASSERT_EQ(reads.size(), 1u);
    EXPECT_TRUE(mlir::isa<mlir::db::ScanNodes>(reads.front().getInputNodes().getDefiningOp()));
}

// MATCH (a:Reaction {stId: 'R-HSA-177934'})-->(b:Complex) RETURN b
const char* const rootPredicateBehindLabelFilter = R"mlir(
func.func @main() {
  %a = db.scan_nodes_by_label(["Reaction"]) : !db.column<!storage.node_id>
  %s1, %e1, %et1, %t1 = db.get_out_edges(%a, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %ls = db.get_node_label_set(%t1) : (!db.column<!storage.node_id>) -> !db.column<!storage.labelset_id>
  %ok = db.check_label_constraint(%ls, ["Complex"]) : (!db.column<!storage.labelset_id>) -> !db.column<!storage.bool>
  %bl, %al = db.filter(%ok, {%t1, %s1}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  %id = db.get_node_properties(%al, "stId") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  %k = db.constant("R-HSA-177934" : !storage.string)
  %mask = db.eq %id, %k : (!db.column<!storage.nullable<!storage.string>>, !db.column<!storage.string>) -> !db.column<!storage.bool>
  %bf = db.filter(%mask, {%bl}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>
  db.output(%bf) names ["b"] : !db.column<!storage.node_id>
  return
}
)mlir";

TEST_F(PushDownFilterTest, sinksRootPredicatePastAnInterveningFilter) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(rootPredicateBehindLabelFilter);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPushDown(*module));
    ASSERT_TRUE(mlir::succeeded(mlir::verify(*module)));

    llvm::SmallVector<mlir::db::GetOutEdges> hops = collect<mlir::db::GetOutEdges>(*module);
    ASSERT_EQ(hops.size(), 1u);
    mlir::db::GetOutEdges hop = hops.front();

    // The label filter stays where it is; the root predicate climbs past it to the scan.
    llvm::SmallVector<mlir::db::FilterOp> filters = collect<mlir::db::FilterOp>(*module);
    ASSERT_EQ(filters.size(), 2u);
    mlir::db::FilterOp seedFilter = filters.front();
    mlir::db::FilterOp labelFilter = filters.back();

    EXPECT_TRUE(seedFilter.getOperation()->isBeforeInBlock(hop.getOperation()));
    EXPECT_TRUE(hop.getOperation()->isBeforeInBlock(labelFilter.getOperation()));

    ASSERT_EQ(seedFilter.getColumnsToFilter().size(), 1u);
    EXPECT_TRUE(mlir::isa<mlir::db::ScanNodesByLabel>(seedFilter.getColumnsToFilter().front().getDefiningOp()));
    EXPECT_EQ(hop.getInputNodes().getDefiningOp(), seedFilter.getOperation());

    llvm::SmallVector<mlir::db::GetNodeProperties> reads = collect<mlir::db::GetNodeProperties>(*module);
    ASSERT_EQ(reads.size(), 1u);
    EXPECT_TRUE(mlir::isa<mlir::db::ScanNodesByLabel>(reads.front().getInputNodes().getDefiningOp()));
}

// MATCH (a:Complex {stId: 'R-HSA-8867037'})-[:hasComponent]->(b)-->(c) RETURN c
const char* const rootPredicateBehindFilterAndHop = R"mlir(
func.func @main() {
  %a = db.scan_nodes_by_label(["Complex"]) : !db.column<!storage.node_id>
  %s1, %e1, %et1, %t1 = db.get_out_edges(%a, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %ok = db.check_edge_type_constraint(%et1, ["hasComponent"]) : (!db.column<!storage.edge_type_id>) -> !db.column<!storage.bool>
  %bl, %al = db.filter(%ok, {%t1, %s1}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  %s2, %e2, %et2, %t2, %ac = db.get_out_edges(%bl, {%al}) : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)
  %id = db.get_node_properties(%ac, "stId") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  %k = db.constant("R-HSA-8867037" : !storage.string)
  %mask = db.eq %id, %k : (!db.column<!storage.nullable<!storage.string>>, !db.column<!storage.string>) -> !db.column<!storage.bool>
  %cf = db.filter(%mask, {%t2}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>
  db.output(%cf) names ["c"] : !db.column<!storage.node_id>
  return
}
)mlir";

TEST_F(PushDownFilterTest, sinksRootPredicatePastAFilterAndASecondHop) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(rootPredicateBehindFilterAndHop);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPushDown(*module));
    ASSERT_TRUE(mlir::succeeded(mlir::verify(*module)));

    llvm::SmallVector<mlir::db::GetOutEdges> hops = collect<mlir::db::GetOutEdges>(*module);
    ASSERT_EQ(hops.size(), 2u);
    mlir::db::GetOutEdges firstHop = hops.front();

    llvm::SmallVector<mlir::db::FilterOp> filters = collect<mlir::db::FilterOp>(*module);
    ASSERT_EQ(filters.size(), 2u);
    mlir::db::FilterOp seedFilter = filters.front();

    EXPECT_TRUE(seedFilter.getOperation()->isBeforeInBlock(firstHop.getOperation()));
    EXPECT_EQ(firstHop.getInputNodes().getDefiningOp(), seedFilter.getOperation());

    llvm::SmallVector<mlir::db::GetNodeProperties> reads = collect<mlir::db::GetNodeProperties>(*module);
    ASSERT_EQ(reads.size(), 1u);
    EXPECT_TRUE(mlir::isa<mlir::db::ScanNodesByLabel>(reads.front().getInputNodes().getDefiningOp()));
}

// MATCH (a)-->(b) WITH a, b ORDER BY a WHERE b.age > 30 RETURN a, b
const char* const neighbourPredicateAfterASort = R"mlir(
func.func @main() {
  %a = db.scan_nodes() : !db.column<!storage.node_id>
  %s, %e, %et, %t = db.get_out_edges(%a, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %ss, %ts = db.sort(%s, %t) keys [0] ascending [true] : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  %age = db.get_node_properties(%ts, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %lim = db.constant(30 : i64)
  %mask = db.gt %age, %lim : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  %sf, %tf = db.filter(%mask, {%ss, %ts}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%sf, %tf) : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

TEST_F(PushDownFilterTest, sinksANeighbourPredicateBelowASort) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(neighbourPredicateAfterASort);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPushDown(*module));
    ASSERT_TRUE(mlir::succeeded(mlir::verify(*module)));

    llvm::SmallVector<mlir::db::FilterOp> filters = collect<mlir::db::FilterOp>(*module);
    ASSERT_EQ(filters.size(), 1u);
    mlir::db::FilterOp filter = filters.front();

    llvm::SmallVector<mlir::db::Sort> sorts = collect<mlir::db::Sort>(*module);
    ASSERT_EQ(sorts.size(), 1u);
    mlir::db::Sort sort = sorts.front();

    EXPECT_TRUE(filter.getOperation()->isBeforeInBlock(sort.getOperation()));
    EXPECT_EQ(sort.getColumns().front().getDefiningOp(), filter.getOperation());
    EXPECT_TRUE(mlir::isa<mlir::db::GetOutEdges>(filter.getColumnsToFilter().front().getDefiningOp()));
}

// MATCH (a)-->(b) WITH a, b, count(*) AS n WHERE b.age > 30 RETURN a, b, n
const char* const neighbourPredicateAfterAGrouping = R"mlir(
func.func @main() {
  %a = db.scan_nodes() : !db.column<!storage.node_id>
  %s, %e, %et, %t = db.get_out_edges(%a, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %gs, %gt, %n = db.group_aggregate(%s, %t, %t) keys 2 aggregates [count_rows] : (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<none>)
  %age = db.get_node_properties(%gt, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %lim = db.constant(30 : i64)
  %mask = db.gt %age, %lim : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  %sf, %tf, %nf = db.filter(%mask, {%gs, %gt, %n}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<none>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<none>)
  db.output(%sf, %tf, %nf) : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<none>
  return
}
)mlir";

TEST_F(PushDownFilterTest, sinksAGroupingKeyPredicateBelowTheGrouping) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(neighbourPredicateAfterAGrouping);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPushDown(*module));
    ASSERT_TRUE(mlir::succeeded(mlir::verify(*module)));

    llvm::SmallVector<mlir::db::FilterOp> filters = collect<mlir::db::FilterOp>(*module);
    ASSERT_EQ(filters.size(), 1u);
    mlir::db::FilterOp filter = filters.front();

    llvm::SmallVector<mlir::db::GroupAggregate> groupings = collect<mlir::db::GroupAggregate>(*module);
    ASSERT_EQ(groupings.size(), 1u);

    EXPECT_TRUE(filter.getOperation()->isBeforeInBlock(groupings.front().getOperation()));
}

// MATCH (a)-->(b) WITH a, b LIMIT 3 WHERE b.age > 30 RETURN a, b
const char* const neighbourPredicateAfterALimit = R"mlir(
func.func @main() {
  %a = db.scan_nodes() : !db.column<!storage.node_id>
  %s, %e, %et, %t = db.get_out_edges(%a, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %ss, %ts = db.limit(%s, %t) count 3 : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  %age = db.get_node_properties(%ts, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %lim = db.constant(30 : i64)
  %mask = db.gt %age, %lim : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  %sf, %tf = db.filter(%mask, {%ss, %ts}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%sf, %tf) : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

// A filter below the limit would keep three rows that pass it, not the ones of the first three
// that do
TEST_F(PushDownFilterTest, leavesANeighbourPredicateAboveALimit) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(neighbourPredicateAfterALimit);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPushDown(*module));
    ASSERT_TRUE(mlir::succeeded(mlir::verify(*module)));

    llvm::SmallVector<mlir::db::FilterOp> filters = collect<mlir::db::FilterOp>(*module);
    ASSERT_EQ(filters.size(), 1u);

    llvm::SmallVector<mlir::db::Limit> limits = collect<mlir::db::Limit>(*module);
    ASSERT_EQ(limits.size(), 1u);

    EXPECT_TRUE(limits.front().getOperation()->isBeforeInBlock(filters.front().getOperation()));
}

// MATCH (a)-->(t)-->(f)-[*0..40]->(l) WHERE f.depart < a.limit RETURN l
const char* const hopPredicateOverACarriedColumn = R"mlir(
func.func @main() {
  %a = db.scan_nodes() : !db.column<!storage.node_id>
  %s1, %e1, %et1, %t = db.get_out_edges(%a, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %s2, %e2, %et2, %f, %ac = db.get_out_edges(%t, {%s1}) : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)
  %wf, %l, %path, %wa = db.explore_paths(%f, {%ac}) forward hops 0 to 40 : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.path_ref>, !db.column<!storage.node_id>)
  %depart = db.get_node_properties(%wf, "depart") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %limit = db.get_node_properties(%wa, "limit") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %mask = db.lt %depart, %limit : (!db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>
  %lf = db.filter(%mask, {%l}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>
  db.output(%lf) : !db.column<!storage.node_id>
  return
}
)mlir";

// f is bound at the second hop and a is carried through it, so that hop's rows hold both
TEST_F(PushDownFilterTest, sinksAPredicateOverAColumnCarriedThroughTheHop) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(hopPredicateOverACarriedColumn);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPushDown(*module));
    ASSERT_TRUE(mlir::succeeded(mlir::verify(*module)));

    llvm::SmallVector<mlir::db::FilterOp> filters = collect<mlir::db::FilterOp>(*module);
    ASSERT_EQ(filters.size(), 1u);
    mlir::db::FilterOp filter = filters.front();

    llvm::SmallVector<mlir::db::ExplorePaths> walks = collect<mlir::db::ExplorePaths>(*module);
    ASSERT_EQ(walks.size(), 1u);
    mlir::db::ExplorePaths walk = walks.front();

    llvm::SmallVector<mlir::db::GetOutEdges> hops = collect<mlir::db::GetOutEdges>(*module);
    ASSERT_EQ(hops.size(), 2u);
    mlir::db::GetOutEdges secondHop = hops.back();

    EXPECT_TRUE(secondHop.getOperation()->isBeforeInBlock(filter.getOperation()));
    EXPECT_TRUE(filter.getOperation()->isBeforeInBlock(walk.getOperation()));
    EXPECT_EQ(walk->getOperand(0).getDefiningOp(), filter.getOperation());

    mlir::db::LtOp comparison = filter.getMask().getDefiningOp<mlir::db::LtOp>();
    ASSERT_TRUE(comparison);

    mlir::db::GetNodeProperties limit = comparison.getRhs().getDefiningOp<mlir::db::GetNodeProperties>();
    ASSERT_TRUE(limit);
    EXPECT_EQ(limit->getOperand(0).getDefiningOp(), secondHop.getOperation());
}

// MATCH (p)-->(f)-[*0..1]->(l) WHERE CASE WHEN f:Founder THEN f.age > 3 ELSE false END RETURN l,
// with the constants the branches read defined after the walk, outside the CASE
const char* const hopPredicateHoldingACase = R"mlir(
func.func @main() {
  %p = db.scan_nodes() : !db.column<!storage.node_id>
  %s, %e, %et, %f = db.get_out_edges(%p, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %wf, %l, %path = db.explore_paths(%f, {}) forward hops 0 to 1 : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.path_ref>)
  %three = db.constant(3 : i64)
  %no = db.constant(false)
  %labels = db.get_node_label_set(%wf) : (!db.column<!storage.node_id>) -> !db.column<!storage.labelset_id>
  %founder = db.check_label_constraint(%labels, ["Founder"]) {nullable} : (!db.column<!storage.labelset_id>) -> !db.column<!storage.bool>
  %case = db.lazy_case({%wf, %founder}) {
  ^bb0(%fIn: !db.column<!storage.node_id>, %founderIn: !db.column<!storage.bool>):
    db.case_yield %founderIn : !db.column<!storage.bool>
  }, {
  ^bb0(%fIn: !db.column<!storage.node_id>, %founderIn: !db.column<!storage.bool>):
    %age = db.get_node_properties(%fIn, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
    %older = db.gt %age, %three : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
    db.case_yield %older : !db.column<!storage.bool>
  }, {
  ^bb0(%fIn: !db.column<!storage.node_id>, %founderIn: !db.column<!storage.bool>):
    db.case_yield %no : !db.column<i1>
  } : (!db.column<!storage.node_id>, !db.column<!storage.bool>) -> !db.column<!storage.nullable<i1>>
  %lf = db.filter(%case, {%l}) : (!db.column<!storage.nullable<i1>>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>
  db.output(%lf) : !db.column<!storage.node_id>
  return
}
)mlir";

// The CASE computes from f alone and raises on no row, so it runs on the hop's rows like any
// other comparison, with the constants its branches read
TEST_F(PushDownFilterTest, sinksAPredicateHoldingACase) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(hopPredicateHoldingACase);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPushDown(*module));
    ASSERT_TRUE(mlir::succeeded(mlir::verify(*module)));

    llvm::SmallVector<mlir::db::FilterOp> filters = collect<mlir::db::FilterOp>(*module);
    ASSERT_EQ(filters.size(), 1u);
    mlir::db::FilterOp filter = filters.front();

    llvm::SmallVector<mlir::db::ExplorePaths> walks = collect<mlir::db::ExplorePaths>(*module);
    ASSERT_EQ(walks.size(), 1u);
    mlir::db::ExplorePaths walk = walks.front();

    EXPECT_TRUE(filter.getOperation()->isBeforeInBlock(walk.getOperation()));
    EXPECT_EQ(walk->getOperand(0).getDefiningOp(), filter.getOperation());
    EXPECT_TRUE(filter.getMask().getDefiningOp<mlir::db::LazyCase>());
}

// MATCH (a)-->(t)-->(f)-[*0..40]->(l) WHERE l.depart < a.limit RETURN l: the walk binds l
const char* const walkEndPredicateOverACarriedColumn = R"mlir(
func.func @main() {
  %a = db.scan_nodes() : !db.column<!storage.node_id>
  %s1, %e1, %et1, %t = db.get_out_edges(%a, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %s2, %e2, %et2, %f, %ac = db.get_out_edges(%t, {%s1}) : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)
  %wf, %l, %path, %wa = db.explore_paths(%f, {%ac}) forward hops 0 to 40 : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.path_ref>, !db.column<!storage.node_id>)
  %depart = db.get_node_properties(%l, "depart") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %limit = db.get_node_properties(%wa, "limit") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %mask = db.lt %depart, %limit : (!db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>
  %lf = db.filter(%mask, {%l}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>
  db.output(%lf) : !db.column<!storage.node_id>
  return
}
)mlir";

TEST_F(PushDownFilterTest, leavesAPredicateOverTheWalksEndAfterTheWalk) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(walkEndPredicateOverACarriedColumn);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPushDown(*module));
    ASSERT_TRUE(mlir::succeeded(mlir::verify(*module)));

    llvm::SmallVector<mlir::db::FilterOp> filters = collect<mlir::db::FilterOp>(*module);
    ASSERT_EQ(filters.size(), 1u);

    llvm::SmallVector<mlir::db::ExplorePaths> walks = collect<mlir::db::ExplorePaths>(*module);
    ASSERT_EQ(walks.size(), 1u);

    EXPECT_TRUE(walks.front().getOperation()->isBeforeInBlock(filters.front().getOperation()));
}

// MATCH (p)-->(f) WITH f, any(y IN [1, 3] WHERE y < f.rank) AS ok MATCH (f)-[*0..1]->(l)
// WHERE f.age > 3 RETURN l, ok, with the predicate's body reading f from above it
const char* const walkCarryingAPredicateReadingTheHop = R"mlir(
func.func @main() {
  %p = db.scan_nodes() : !db.column<!storage.node_id>
  %s, %e, %et, %f = db.get_out_edges(%p, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %ys = db.constant([1, 3])
  %ok = db.list_predicate(%ys, {}) kind any {
  ^bb0(%y: !db.column<none>, %tag: !db.column<ui64>):
    %rank = db.get_node_properties(%f, "rank") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
    %below = db.lt %y, %rank : (!db.column<none>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>
    db.comprehension_yield tag %tag, %below : !db.column<!storage.bool>
  } : (!db.column<!storage.list<i64>>) -> !db.column<!storage.bool>
  %wf, %l, %path, %wok = db.explore_paths(%f, {%ok}) forward hops 0 to 1 : (!db.column<!storage.node_id>, !db.column<!storage.bool>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.path_ref>, !db.column<!storage.bool>)
  %three = db.constant(3 : i64)
  %age = db.get_node_properties(%wf, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %older = db.gt %age, %three : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  %lf, %okf = db.filter(%older, {%l, %wok}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.bool>) -> (!db.column<!storage.node_id>, !db.column<!storage.bool>)
  db.output(%lf, %okf) : !db.column<!storage.node_id>, !db.column<!storage.bool>
  return
}
)mlir";

// The filter lands on the hop's rows, ahead of the predicate, which then reads f on the rows it
// keeps rather than on every row of the hop
TEST_F(PushDownFilterTest, feedsTheSunkFilterToABodyReadingTheHopFromAbove) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(walkCarryingAPredicateReadingTheHop);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPushDown(*module));
    ASSERT_TRUE(mlir::succeeded(mlir::verify(*module)));

    llvm::SmallVector<mlir::db::FilterOp> filters = collect<mlir::db::FilterOp>(*module);
    ASSERT_EQ(filters.size(), 1u);
    mlir::Operation* const filterOp = filters.front().getOperation();

    llvm::SmallVector<mlir::db::ListPredicate> predicates = collect<mlir::db::ListPredicate>(*module);
    ASSERT_EQ(predicates.size(), 1u);
    EXPECT_TRUE(filterOp->isBeforeInBlock(predicates.front().getOperation()));

    llvm::SmallVector<mlir::db::GetNodeProperties> ranks;
    for (mlir::db::GetNodeProperties read : collect<mlir::db::GetNodeProperties>(*module)) {
        if (read.getProperty() == "rank") {
            ranks.push_back(read);
        }
    }

    ASSERT_EQ(ranks.size(), 1u);
    EXPECT_EQ(ranks.front().getInputNodes().getDefiningOp(), filterOp);
}

// MATCH (p)-->(f)-[*0..1]->(l) WHERE any(y IN range(1, 50000) WHERE y < f.rank) RETURN l
const char* const walkEndPredicateRepeatingABody = R"mlir(
func.func @main() {
  %p = db.scan_nodes() : !db.column<!storage.node_id>
  %s, %e, %et, %f = db.get_out_edges(%p, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %wf, %l, %path = db.explore_paths(%f, {}) forward hops 0 to 1 : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.path_ref>)
  %one = db.constant(1 : i64)
  %many = db.constant(50000 : i64)
  %ys = db.range(%one, %many) : (!db.column<i64>, !db.column<i64>) -> !db.column<!storage.list<i64>>
  %ok = db.list_predicate(%ys, {%wf}) kind any {
  ^bb0(%y: !db.column<none>, %tag: !db.column<ui64>, %fIn: !db.column<!storage.node_id>):
    %rank = db.get_node_properties(%fIn, "rank") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
    %below = db.lt %y, %rank : (!db.column<none>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>
    db.comprehension_yield tag %tag, %below : !db.column<!storage.bool>
  } : (!db.column<!storage.list<i64>>, !db.column<!storage.node_id>) -> !db.column<!storage.bool>
  %lf = db.filter(%ok, {%l}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>
  db.output(%lf) : !db.column<!storage.node_id>
  return
}
)mlir";

// The predicate reads f alone, so it runs its body on each of the hop's rows rather than on
// each of the walk's paths
TEST_F(PushDownFilterTest, sinksAPredicateRepeatingABody) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(walkEndPredicateRepeatingABody);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPushDown(*module));
    ASSERT_TRUE(mlir::succeeded(mlir::verify(*module)));

    llvm::SmallVector<mlir::db::FilterOp> filters = collect<mlir::db::FilterOp>(*module);
    ASSERT_EQ(filters.size(), 1u);
    mlir::db::FilterOp filter = filters.front();

    llvm::SmallVector<mlir::db::ExplorePaths> walks = collect<mlir::db::ExplorePaths>(*module);
    ASSERT_EQ(walks.size(), 1u);
    mlir::db::ExplorePaths walk = walks.front();

    EXPECT_TRUE(filter.getOperation()->isBeforeInBlock(walk.getOperation()));
    EXPECT_EQ(walk->getOperand(0).getDefiningOp(), filter.getOperation());
    EXPECT_TRUE(filter.getMask().getDefiningOp<mlir::db::ListPredicate>());
}
