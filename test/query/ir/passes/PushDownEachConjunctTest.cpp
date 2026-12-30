#include <gtest/gtest.h>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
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

// A filter whose mask is a conjunction places each conjunct where its own inputs are bound,
// not where the last input of the whole conjunction is
class PushDownEachConjunctTest : public ::testing::Test {
protected:
    PushDownEachConjunctTest() {
        _context.getOrLoadDialect<mlir::func::FuncDialect>();
        _context.getOrLoadDialect<mlir::storage::Storage>();
        _context.getOrLoadDialect<mlir::db::DB>();
    }

    void pushDown(const char* programText, mlir::OwningOpRef<mlir::ModuleOp>& module) {
        module = mlir::parseSourceString<mlir::ModuleOp>(programText, mlir::ParserConfig(&_context));
        ASSERT_TRUE(module);

        mlir::PassManager passManager(&_context);
        passManager.addPass(mlir::db::createPushDownFilters());

        ASSERT_TRUE(mlir::succeeded(passManager.run(*module)));
        ASSERT_TRUE(mlir::succeeded(mlir::verify(*module)));
    }

    db::IRContext _context;
};

// MATCH (a)-->(b) WHERE 30 < a.age <= b.age RETURN a, b
const char* const chainOverAHop = R"mlir(
func.func @main() {
  %a = db.scan_nodes() : !db.column<!storage.node_id>
  %s, %e, %et, %t = db.get_out_edges(%a, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %lim = db.constant(30 : i64)
  %sage = db.get_node_properties(%s, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %low = db.lt %lim, %sage : (!db.column<i64>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>
  %tage = db.get_node_properties(%t, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %ordered = db.lte %sage, %tage : (!db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>
  %both = db.and %low, %ordered : (!db.column<!storage.bool>, !db.column<!storage.bool>) -> !db.column<!storage.bool>
  %sf, %tf = db.filter(%both, {%s, %t}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%sf, %tf) : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

TEST_F(PushDownEachConjunctTest, testsTheScannedNodeBeforeTheHop) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    ASSERT_NO_FATAL_FAILURE(pushDown(chainOverAHop, module));

    llvm::SmallVector<mlir::db::FilterOp> filters = collect<mlir::db::FilterOp>(*module);
    ASSERT_EQ(filters.size(), 2u);

    mlir::db::FilterOp scanFilter = filters[0];
    mlir::db::FilterOp hopFilter = filters[1];
    EXPECT_TRUE(mlir::isa<mlir::db::ScanNodes>(scanFilter.getColumnsToFilter().front().getDefiningOp()));
    EXPECT_TRUE(mlir::isa<mlir::db::LtOp>(scanFilter.getMask().getDefiningOp()));

    llvm::SmallVector<mlir::db::GetOutEdges> hops = collect<mlir::db::GetOutEdges>(*module);
    ASSERT_EQ(hops.size(), 1u);
    EXPECT_EQ(hops.front().getInputNodes().getDefiningOp(), scanFilter.getOperation());

    EXPECT_TRUE(mlir::isa<mlir::db::LteOp>(hopFilter.getMask().getDefiningOp()));
    EXPECT_EQ(countOps<mlir::db::AndOp>(*module), 0u);
}

// MATCH (a)-->(b)-->(c) WHERE 30 < a.age <= b.age RETURN a, b, c: the second link moves only
// as far as the first hop, where the whole conjunction went before
const char* const chainOverTwoHops = R"mlir(
func.func @main() {
  %a = db.scan_nodes() : !db.column<!storage.node_id>
  %s, %e, %et, %t = db.get_out_edges(%a, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %s2, %e2, %et2, %t2, %sc = db.get_out_edges(%t, {%s}) : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)
  %lim = db.constant(30 : i64)
  %sage = db.get_node_properties(%sc, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %low = db.lt %lim, %sage : (!db.column<i64>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>
  %tage = db.get_node_properties(%s2, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %ordered = db.lte %sage, %tage : (!db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>
  %both = db.and %low, %ordered : (!db.column<!storage.bool>, !db.column<!storage.bool>) -> !db.column<!storage.bool>
  %af, %bf, %cf = db.filter(%both, {%sc, %s2, %t2}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%af, %bf, %cf) : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

TEST_F(PushDownEachConjunctTest, testsEachLinkAfterTheOpBindingItsInputs) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    ASSERT_NO_FATAL_FAILURE(pushDown(chainOverTwoHops, module));

    llvm::SmallVector<mlir::db::GetOutEdges> hops = collect<mlir::db::GetOutEdges>(*module);
    ASSERT_EQ(hops.size(), 2u);

    llvm::SmallVector<mlir::db::FilterOp> filters = collect<mlir::db::FilterOp>(*module);
    ASSERT_EQ(filters.size(), 2u);

    mlir::db::FilterOp scanFilter = filters[0];
    EXPECT_TRUE(mlir::isa<mlir::db::LtOp>(scanFilter.getMask().getDefiningOp()));
    EXPECT_EQ(hops[0].getInputNodes().getDefiningOp(), scanFilter.getOperation());

    mlir::db::FilterOp hopFilter = filters[1];
    EXPECT_TRUE(mlir::isa<mlir::db::LteOp>(hopFilter.getMask().getDefiningOp()));
    EXPECT_EQ(hopFilter.getColumnsToFilter().front().getDefiningOp(), hops[0].getOperation());
    EXPECT_EQ(hops[1].getInputNodes().getDefiningOp(), hopFilter.getOperation());
}

// MATCH (a)-->(b) WHERE a.age > 30 AND b.age < 40 RETURN a, b, written as one filter: the
// conjunct on b is bound by the hop right before it and stays
const char* const twoNodesOverAHop = R"mlir(
func.func @main() {
  %a = db.scan_nodes() : !db.column<!storage.node_id>
  %s, %e, %et, %t = db.get_out_edges(%a, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %sage = db.get_node_properties(%s, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %thirty = db.constant(30 : i64)
  %older = db.gt %sage, %thirty : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  %tage = db.get_node_properties(%t, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %forty = db.constant(40 : i64)
  %younger = db.lt %tage, %forty : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  %both = db.and %older, %younger : (!db.column<!storage.bool>, !db.column<!storage.bool>) -> !db.column<!storage.bool>
  %sf, %tf = db.filter(%both, {%s, %t}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%sf, %tf) : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

TEST_F(PushDownEachConjunctTest, leavesTheConjunctTheHopBinds) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    ASSERT_NO_FATAL_FAILURE(pushDown(twoNodesOverAHop, module));

    llvm::SmallVector<mlir::db::FilterOp> filters = collect<mlir::db::FilterOp>(*module);
    ASSERT_EQ(filters.size(), 2u);

    mlir::db::FilterOp scanFilter = filters[0];
    EXPECT_TRUE(mlir::isa<mlir::db::ScanNodes>(scanFilter.getColumnsToFilter().front().getDefiningOp()));
    EXPECT_TRUE(mlir::isa<mlir::db::GtOp>(scanFilter.getMask().getDefiningOp()));

    mlir::db::FilterOp hopFilter = filters[1];
    EXPECT_TRUE(mlir::isa<mlir::db::GetOutEdges>(hopFilter.getColumnsToFilter().front().getDefiningOp()));
    EXPECT_TRUE(mlir::isa<mlir::db::LtOp>(hopFilter.getMask().getDefiningOp()));
    EXPECT_EQ(countOps<mlir::db::AndOp>(*module), 0u);
}

// MATCH (a)-->(b) WHERE a.age > 30 AND a.age < 40 RETURN a, b: both conjuncts are bound at
// the scan, so the conjunction moves there whole
const char* const oneNodeOverAHop = R"mlir(
func.func @main() {
  %a = db.scan_nodes() : !db.column<!storage.node_id>
  %s, %e, %et, %t = db.get_out_edges(%a, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %sage = db.get_node_properties(%s, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %thirty = db.constant(30 : i64)
  %older = db.gt %sage, %thirty : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  %forty = db.constant(40 : i64)
  %younger = db.lt %sage, %forty : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  %both = db.and %older, %younger : (!db.column<!storage.bool>, !db.column<!storage.bool>) -> !db.column<!storage.bool>
  %sf, %tf = db.filter(%both, {%s, %t}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%sf, %tf) : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

TEST_F(PushDownEachConjunctTest, movesAConjunctionBoundAtOneOpWhole) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    ASSERT_NO_FATAL_FAILURE(pushDown(oneNodeOverAHop, module));

    llvm::SmallVector<mlir::db::FilterOp> filters = collect<mlir::db::FilterOp>(*module);
    ASSERT_EQ(filters.size(), 1u);

    mlir::db::FilterOp scanFilter = filters[0];
    EXPECT_TRUE(mlir::isa<mlir::db::ScanNodes>(scanFilter.getColumnsToFilter().front().getDefiningOp()));
    EXPECT_TRUE(mlir::isa<mlir::db::AndOp>(scanFilter.getMask().getDefiningOp()));
}

// The same filter, where the conjunct on a holds a type-erased cell: an `and` over it raises
// on a cell holding no boolean, so its conjuncts are not applied apart
const char* const cellConjunctOverAHop = R"mlir(
func.func @main() {
  %a = db.scan_nodes() : !db.column<!storage.node_id>
  %s, %e, %et, %t = db.get_out_edges(%a, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %flags = db.get_node_properties(%s, "flags") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.list<!storage.any>>>
  %first = db.constant(0 : i64)
  %flag = db.list_index %flags, %first : (!db.column<!storage.nullable<!storage.list<!storage.any>>>, !db.column<i64>) -> !db.column<!storage.any>
  %tage = db.get_node_properties(%t, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %forty = db.constant(40 : i64)
  %younger = db.lt %tage, %forty : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  %both = db.and %flag, %younger : (!db.column<!storage.any>, !db.column<!storage.bool>) -> !db.column<!storage.bool>
  %sf, %tf = db.filter(%both, {%s, %t}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%sf, %tf) : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

TEST_F(PushDownEachConjunctTest, keepsAConjunctionThatMayRaiseWhole) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    ASSERT_NO_FATAL_FAILURE(pushDown(cellConjunctOverAHop, module));

    llvm::SmallVector<mlir::db::FilterOp> filters = collect<mlir::db::FilterOp>(*module);
    ASSERT_EQ(filters.size(), 1u);

    mlir::db::FilterOp filter = filters[0];
    EXPECT_TRUE(mlir::isa<mlir::db::GetOutEdges>(filter.getColumnsToFilter().front().getDefiningOp()));
    EXPECT_TRUE(mlir::isa<mlir::db::AndOp>(filter.getMask().getDefiningOp()));
}
