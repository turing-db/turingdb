#include <gtest/gtest.h>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/IR/OwningOpRef.h"
#include "mlir/Parser/Parser.h"
#include "llvm/ADT/SmallVector.h"

#include "DBCostModelSettings.h"
#include "DBDialect.h"
#include "DBOps.h"
#include "DBStagePlanner.h"
#include "DBWrittenOrder.h"
#include "IRContext.h"
#include "StorageDialect.h"

#include "IRTestOps.h"

using namespace turing::test;

// A list comprehension, any(), all(), none(), single() or reduce() runs its body once per
// element of the row's list, so the stage planner ranks it by its body times the list's length
class StagePlannerElementBodyCostTest : public ::testing::Test {
protected:
    StagePlannerElementBodyCostTest() {
        _context.getOrLoadDialect<mlir::func::FuncDialect>();
        _context.getOrLoadDialect<mlir::storage::Storage>();
        _context.getOrLoadDialect<mlir::db::DB>();
    }

    mlir::OwningOpRef<mlir::ModuleOp> parse(const char* programText) {
        return mlir::parseSourceString<mlir::ModuleOp>(programText, mlir::ParserConfig(&_context));
    }

    // Plans the one filter of @param module, each conjunct keeping half the rows it tests
    static bool plan(mlir::ModuleOp module, mlir::db::DBStagePlanner::FilterStages& stages) {
        llvm::SmallVector<mlir::db::FilterOp> filters = collect<mlir::db::FilterOp>(module);
        if (filters.size() != 1) {
            return false;
        }

        const auto selectivityOf = [](mlir::Value predicate) {
            return 0.5;
        };

        const mlir::db::DBWrittenOrder writtenOrder;
        const mlir::db::CostModelSettings costModel;
        mlir::db::DBStagePlanner planner(&writtenOrder, costModel);

        return planner.plan(filters.front(), selectivityOf, stages);
    }

    db::IRContext _context;
};

// MATCH (a) WHERE any(y IN range(1, 100000) WHERE y > id(a)) AND a.name STARTS WITH 'G' RETURN a
const char* const predicateOverALongRange = R"mlir(
func.func @main() {
  %a = db.scan_nodes() : !db.column<!storage.node_id>
  %one = db.constant(1 : i64)
  %last = db.constant(100000 : i64)
  %ys = db.range(%one, %last) : (!db.column<i64>, !db.column<i64>) -> !db.column<!storage.list<i64>>
  %id = db.element_id(%a) : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %any = db.list_predicate(%ys, {%id}) kind any {
  ^bb0(%y: !db.column<none>, %tag: !db.column<ui64>, %idIn: !db.column<!storage.nullable<i64>>):
    %above = db.gt %y, %idIn : (!db.column<none>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>
    db.comprehension_yield tag %tag, %above : !db.column<!storage.bool>
  } : (!db.column<!storage.list<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>
  %g = db.constant("G" : !storage.string)
  %name = db.get_node_properties(%a, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  %initial = db.starts_with %name, %g : (!db.column<!storage.nullable<!storage.string>>, !db.column<!storage.string>) -> !db.column<!storage.bool>
  %mask = db.and %any, %initial : (!db.column<!storage.bool>, !db.column<!storage.bool>) -> !db.column<!storage.bool>
  %af = db.filter(%mask, {%a}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>
  db.output(%af) : !db.column<!storage.node_id>
  return
}
)mlir";

// The body compares 100,000 elements per row, the STARTS WITH reads one property
TEST_F(StagePlannerElementBodyCostTest, ranksABodyByTheElementsOfItsList) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(predicateOverALongRange);
    ASSERT_TRUE(module);

    mlir::db::DBStagePlanner::FilterStages stages;
    ASSERT_TRUE(plan(*module, stages));
    ASSERT_EQ(stages._conjuncts.size(), 2u);

    EXPECT_TRUE(stages._conjuncts.front().getDefiningOp<mlir::db::StartsWithOp>());
    EXPECT_TRUE(stages._conjuncts.back().getDefiningOp<mlir::db::ListPredicate>());
}

// MATCH (a) WHERE any(y IN [1, 3] WHERE y > id(a)) AND a.name STARTS WITH 'G' RETURN a
const char* const predicateOverTwoElements = R"mlir(
func.func @main() {
  %a = db.scan_nodes() : !db.column<!storage.node_id>
  %ys = db.constant([1, 3])
  %id = db.element_id(%a) : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %any = db.list_predicate(%ys, {%id}) kind any {
  ^bb0(%y: !db.column<none>, %tag: !db.column<ui64>, %idIn: !db.column<!storage.nullable<i64>>):
    %above = db.gt %y, %idIn : (!db.column<none>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>
    db.comprehension_yield tag %tag, %above : !db.column<!storage.bool>
  } : (!db.column<!storage.list<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>
  %g = db.constant("G" : !storage.string)
  %name = db.get_node_properties(%a, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  %initial = db.starts_with %name, %g : (!db.column<!storage.nullable<!storage.string>>, !db.column<!storage.string>) -> !db.column<!storage.bool>
  %mask = db.and %any, %initial : (!db.column<!storage.bool>, !db.column<!storage.bool>) -> !db.column<!storage.bool>
  %af = db.filter(%mask, {%a}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>
  db.output(%af) : !db.column<!storage.node_id>
  return
}
)mlir";

// Two comparisons cost less than a property read, so a short list stays ahead
TEST_F(StagePlannerElementBodyCostTest, ranksAShortListAheadOfAPropertyRead) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(predicateOverTwoElements);
    ASSERT_TRUE(module);

    mlir::db::DBStagePlanner::FilterStages stages;
    ASSERT_TRUE(plan(*module, stages));
    ASSERT_EQ(stages._conjuncts.size(), 2u);

    EXPECT_TRUE(stages._conjuncts.front().getDefiningOp<mlir::db::ListPredicate>());
    EXPECT_TRUE(stages._conjuncts.back().getDefiningOp<mlir::db::StartsWithOp>());
}

// MATCH (a) WHERE any(x IN [1, ..., 8] WHERE any(y IN [1, ..., 8] WHERE y > id(a)))
// AND any(z IN [1, ..., 20] WHERE z > id(a) OR z < id(a)) RETURN a
const char* const nestedPredicateBesideAFlatOne = R"mlir(
func.func @main() {
  %a = db.scan_nodes() : !db.column<!storage.node_id>
  %xs = db.constant([1, 2, 3, 4, 5, 6, 7, 8])
  %id = db.element_id(%a) : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %nested = db.list_predicate(%xs, {%id}) kind any {
  ^bb0(%x: !db.column<none>, %tag: !db.column<ui64>, %idIn: !db.column<!storage.nullable<i64>>):
    %ys = db.constant([1, 2, 3, 4, 5, 6, 7, 8])
    %inner = db.list_predicate(%ys, {%idIn}) kind any {
    ^bb0(%y: !db.column<none>, %innerTag: !db.column<ui64>, %innerID: !db.column<!storage.nullable<i64>>):
      %above = db.gt %y, %innerID : (!db.column<none>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>
      db.comprehension_yield tag %innerTag, %above : !db.column<!storage.bool>
    } : (!db.column<!storage.list<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>
    db.comprehension_yield tag %tag, %inner : !db.column<!storage.bool>
  } : (!db.column<!storage.list<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>
  %zs = db.constant([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20])
  %flat = db.list_predicate(%zs, {%id}) kind any {
  ^bb0(%z: !db.column<none>, %tag: !db.column<ui64>, %idIn: !db.column<!storage.nullable<i64>>):
    %above = db.gt %z, %idIn : (!db.column<none>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>
    %below = db.lt %z, %idIn : (!db.column<none>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>
    %either = db.or %above, %below : (!db.column<!storage.bool>, !db.column<!storage.bool>) -> !db.column<!storage.bool>
    db.comprehension_yield tag %tag, %either : !db.column<!storage.bool>
  } : (!db.column<!storage.list<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>
  %mask = db.and %nested, %flat : (!db.column<!storage.bool>, !db.column<!storage.bool>) -> !db.column<!storage.bool>
  %af = db.filter(%mask, {%a}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>
  db.output(%af) : !db.column<!storage.node_id>
  return
}
)mlir";

// The nested body runs 8 x 8 = 64 times per row, the flat one 20 times: counting the inner
// body once per outer element alone would put the nested predicate first
TEST_F(StagePlannerElementBodyCostTest, multipliesTheElementsOfNestedBodies) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(nestedPredicateBesideAFlatOne);
    ASSERT_TRUE(module);

    mlir::db::DBStagePlanner::FilterStages stages;
    ASSERT_TRUE(plan(*module, stages));
    ASSERT_EQ(stages._conjuncts.size(), 2u);

    llvm::SmallVector<mlir::db::AndOp> conjunctions = collect<mlir::db::AndOp>(*module);
    ASSERT_EQ(conjunctions.size(), 1u);

    mlir::db::AndOp conjunction = conjunctions.front();
    EXPECT_EQ(stages._conjuncts.front(), conjunction.getRhs());
    EXPECT_EQ(stages._conjuncts.back(), conjunction.getLhs());
}
