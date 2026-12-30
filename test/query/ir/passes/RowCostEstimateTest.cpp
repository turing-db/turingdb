#include <gtest/gtest.h>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/IR/OwningOpRef.h"
#include "mlir/Parser/Parser.h"
#include "llvm/ADT/DenseMap.h"
#include "llvm/ADT/SmallVector.h"

#include "DBCostModelSettings.h"
#include "DBDialect.h"
#include "DBOps.h"
#include "DBRowEstimator.h"
#include "IRContext.h"
#include "StorageDialect.h"

#include "IRTestOps.h"

using namespace turing::test;

namespace {

// MATCH (c) RETURN [x IN range(1, 1000) | x * c.age]
const char* const comprehensionOverARange = R"mlir(
func.func @main() {
  %0 = db.scan_nodes() : !db.column<!storage.node_id>
  %1 = db.constant(1 : i64)
  %2 = db.constant(1000 : i64)
  %3 = db.range(%1, %2) : (!db.column<i64>, !db.column<i64>) -> !db.column<!storage.list<i64>>
  %4 = db.get_node_properties(%0, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %5 = db.list_comprehension(%3, {%4}) {
  ^bb0(%arg0: !db.column<none>, %arg1: !db.column<ui64>, %arg2: !db.column<!storage.nullable<i64>>):
    %6 = db.mul %arg0, %arg2 : (!db.column<none>, !db.column<!storage.nullable<i64>>) -> !db.column<none>
    db.comprehension_yield tag %arg1, %6 : !db.column<none>
  } : (!db.column<!storage.list<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.nullable<!storage.list<none>>>
  db.output(%5) names ["l"] : !db.column<!storage.nullable<!storage.list<none>>>
  return
}
)mlir";

// MATCH (n) RETURN n, 1 = 1000: the comparison holds one value for every row
const char* const comparisonOfConstants = R"mlir(
func.func @main() {
  %0 = db.scan_nodes() : !db.column<!storage.node_id>
  %1 = db.constant(1 : i64)
  %2 = db.constant(1000 : i64)
  %same = db.eq %1, %2 : (!db.column<i64>, !db.column<i64>) -> !db.column<!storage.bool>
  db.output(%0, %same) names ["n", "same"] : !db.column<!storage.node_id>, !db.column<!storage.bool>
  return
}
)mlir";

// MATCH (c) RETURN [x IN [1, ..., 8] | [y IN [1, ..., 8] | x * y * c.age]]
const char* const nestedComprehensions = R"mlir(
func.func @main() {
  %0 = db.scan_nodes() : !db.column<!storage.node_id>
  %xs = db.constant([1, 2, 3, 4, 5, 6, 7, 8])
  %4 = db.get_node_properties(%0, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %5 = db.list_comprehension(%xs, {%4}) {
  ^bb0(%x: !db.column<none>, %tag: !db.column<ui64>, %age: !db.column<!storage.nullable<i64>>):
    %ys = db.constant([1, 2, 3, 4, 5, 6, 7, 8])
    %inner = db.list_comprehension(%ys, {%x, %age}) {
    ^bb0(%y: !db.column<none>, %innerTag: !db.column<ui64>, %xIn: !db.column<none>, %ageIn: !db.column<!storage.nullable<i64>>):
      %xy = db.mul %xIn, %y : (!db.column<none>, !db.column<none>) -> !db.column<none>
      %xyAge = db.mul %xy, %ageIn : (!db.column<none>, !db.column<!storage.nullable<i64>>) -> !db.column<none>
      db.comprehension_yield tag %innerTag, %xyAge : !db.column<none>
    } : (!db.column<!storage.list<i64>>, !db.column<none>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.nullable<!storage.list<none>>>
    db.comprehension_yield tag %tag, %inner : !db.column<!storage.nullable<!storage.list<none>>>
  } : (!db.column<!storage.list<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.nullable<!storage.list<!storage.nullable<!storage.list<none>>>>>
  db.output(%5) names ["l"] : !db.column<!storage.nullable<!storage.list<!storage.nullable<!storage.list<none>>>>>
  return
}
)mlir";

// MATCH (a) WHERE EXISTS { (a)-->()-->() } RETURN a
const char* const existsOverTwoHops = R"mlir(
func.func @main() {
  %0 = db.scan_nodes() : !db.column<!storage.node_id>
  %1 = db.exists_subquery(%0) carries_scope {
  ^bb0(%arg0: !db.column<!storage.node_id>, %arg1: !db.column<ui64>):
    %7, %8, %9, %10, %11 = db.get_out_edges(%arg0, {%arg1}) : (!db.column<!storage.node_id>, !db.column<ui64>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<ui64>)
    %12, %13, %14, %15, %16 = db.get_out_edges(%10, {%11}) : (!db.column<!storage.node_id>, !db.column<ui64>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<ui64>)
    db.exists_yield %16, {}
  } : (!db.column<!storage.node_id>) -> !db.column<!storage.bool>
  %6 = db.filter(%1, {%0}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>
  db.output(%6) names ["a"] : !db.column<!storage.node_id>
  return
}
)mlir";

// MATCH (a) WHERE EXISTS { MATCH (a)-[*1..3]->() } RETURN a
const char* const existsOverAWalk = R"mlir(
func.func @main() {
  %0 = db.scan_nodes() : !db.column<!storage.node_id>
  %1 = db.exists_subquery(%0) carries_scope {
  ^bb0(%arg0: !db.column<!storage.node_id>, %arg1: !db.column<ui64>):
    %7, %8, %9, %10 = db.explore_paths(%arg0, {%arg1}) forward hops 1 to 3 : (!db.column<!storage.node_id>, !db.column<ui64>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.path_ref>, !db.column<ui64>)
    db.exists_yield %10, {}
  } : (!db.column<!storage.node_id>) -> !db.column<!storage.bool>
  %6 = db.filter(%1, {%0}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>
  db.output(%6) names ["a"] : !db.column<!storage.node_id>
  return
}
)mlir";

// MATCH (a) WHERE EXISTS { (a)-[:KNOWS]->(b:Person)-[:LIKES]->(:Hobby) } RETURN a
const char* const existsOverTypedHops = R"mlir(
func.func @main() {
  %0 = db.scan_nodes() : !db.column<!storage.node_id>
  %1 = db.exists_subquery(%0) carries_scope {
  ^bb0(%arg0: !db.column<!storage.node_id>, %arg1: !db.column<ui64>):
    %7, %8, %9, %10, %11 = db.get_out_edges_by_type_and_label(%arg0, ["KNOWS"], ["Person"], {%arg1}) : (!db.column<!storage.node_id>, !db.column<ui64>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<ui64>)
    %12, %13, %14, %15, %16 = db.get_in_edges_by_type(%10, ["LIKES"], {%11}) : (!db.column<!storage.node_id>, !db.column<ui64>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<ui64>)
    db.exists_yield %16, {}
  } : (!db.column<!storage.node_id>) -> !db.column<!storage.bool>
  %6 = db.filter(%1, {%0}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>
  db.output(%6) names ["a"] : !db.column<!storage.node_id>
  return
}
)mlir";

}

// estimateRowCost, which the stage planner and form_dependent_factors both cost an op's rows by:
// a comparison of two scalar columns is 1, an op of RowCostOpInterface states its own cost, a
// body runs once per element of the list it reads, or once per row, and an op of a body once per
// row the hops before it make, as many as an uncountable source with no statistic of the graph
class RowCostEstimateTest : public ::testing::Test {
protected:
    RowCostEstimateTest() {
        _context.getOrLoadDialect<mlir::func::FuncDialect>();
        _context.getOrLoadDialect<mlir::storage::Storage>();
        _context.getOrLoadDialect<mlir::db::DB>();
    }

    // The cost of the first op of @param OpType in @param programText that no other op of that
    // type holds
    template <typename OpType>
    double costOfOutermost(const char* programText, const mlir::db::CostModelSettings& costModel) {
        const mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(programText, mlir::ParserConfig(&_context));
        EXPECT_TRUE(module);
        if (!module) {
            return -1;
        }

        for (OpType op : collect<OpType>(*module)) {
            if (!op->template getParentOfType<OpType>()) {
                llvm::DenseMap<mlir::Value, bool> constantColumns;
                return mlir::db::estimateRowCost(op.getOperation(), costModel, constantColumns);
            }
        }

        ADD_FAILURE() << "no op of the type";
        return -1;
    }

    const mlir::db::CostModelSettings _costModel;
    db::IRContext _context;
};

// The comprehension itself, then a multiplication for each of the 1,000 elements
TEST_F(RowCostEstimateTest, runsAComprehensionBodyOncePerElementOfARange) {
    EXPECT_DOUBLE_EQ(costOfOutermost<mlir::db::ListComprehension>(comprehensionOverARange, _costModel), 1001.0);
}

TEST_F(RowCostEstimateTest, costsNothingForAColumnHoldingOneValueForEveryRow) {
    EXPECT_DOUBLE_EQ(costOfOutermost<mlir::db::Range>(comprehensionOverARange, _costModel), 0.0);
    EXPECT_DOUBLE_EQ(costOfOutermost<mlir::db::EqOp>(comparisonOfConstants, _costModel), 0.0);
}

// Outer comprehension 1, inner comprehension 8 x 1, two multiplications 8 x 8 x 2
TEST_F(RowCostEstimateTest, multipliesTheElementsOfNestedBodies) {
    EXPECT_DOUBLE_EQ(costOfOutermost<mlir::db::ListComprehension>(nestedComprehensions, _costModel), 1.0 + 8.0 + 128.0);
}

TEST_F(RowCostEstimateTest, readsStorageForEachHopOfABodyPerRowOfTheHopBefore) {
    const double expected = 1.0 + (1.0 + _costModel._uncountableRows) * _costModel._storageReadRowCost;
    EXPECT_DOUBLE_EQ(costOfOutermost<mlir::db::ExistsSubquery>(existsOverTwoHops, _costModel), expected);
}

TEST_F(RowCostEstimateTest, readsStorageForEachTypedOrLabelledHopOfABodyPerRowOfTheHopBefore) {
    const double expected = 1.0 + (1.0 + _costModel._uncountableRows) * _costModel._storageReadRowCost;
    EXPECT_DOUBLE_EQ(costOfOutermost<mlir::db::ExistsSubquery>(existsOverTypedHops, _costModel), expected);
}

TEST_F(RowCostEstimateTest, readsStorageForAWalkInABody) {
    const double expected = 1.0 + _costModel._storageReadRowCost;
    EXPECT_DOUBLE_EQ(costOfOutermost<mlir::db::ExistsSubquery>(existsOverAWalk, _costModel), expected);
}

TEST_F(RowCostEstimateTest, readsTheCostsOfTheSettings) {
    mlir::db::CostModelSettings costModel;
    costModel._storageReadRowCost = 7.0;

    EXPECT_DOUBLE_EQ(costOfOutermost<mlir::db::ExistsSubquery>(existsOverTwoHops, costModel), 78.0);
    EXPECT_DOUBLE_EQ(costOfOutermost<mlir::db::ExistsSubquery>(existsOverAWalk, costModel), 8.0);
    EXPECT_DOUBLE_EQ(costOfOutermost<mlir::db::ListComprehension>(comprehensionOverARange, costModel), 1001.0);
}

TEST_F(RowCostEstimateTest, costsAPropertyReadAsAStorageRead) {
    EXPECT_DOUBLE_EQ(costOfOutermost<mlir::db::GetNodeProperties>(comprehensionOverARange, _costModel), _costModel._storageReadRowCost);
}
