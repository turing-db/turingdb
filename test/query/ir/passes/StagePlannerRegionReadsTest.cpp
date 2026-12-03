#include <gtest/gtest.h>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/IR/OwningOpRef.h"
#include "mlir/Parser/Parser.h"
#include "llvm/ADT/STLExtras.h"
#include "llvm/ADT/SmallVector.h"

#include "DBDialect.h"
#include "DBOps.h"
#include "DBStagePlanner.h"
#include "DBWrittenOrder.h"
#include "StorageDialect.h"

#include "IRTestOps.h"

using namespace turing::test;

// A CASE conjunct's branches read columns from above the CASE. A stage running the CASE after
// another stage's filter reads them on that filter's rows, and pays for what the branches compute.
class StagePlannerRegionReadsTest : public ::testing::Test {
protected:
    StagePlannerRegionReadsTest() {
        _context.getOrLoadDialect<mlir::func::FuncDialect>();
        _context.getOrLoadDialect<mlir::storage::Storage>();
        _context.getOrLoadDialect<mlir::db::DB>();
    }

    mlir::OwningOpRef<mlir::ModuleOp> parse(const char* programText) {
        return mlir::parseSourceString<mlir::ModuleOp>(programText, mlir::ParserConfig(&_context));
    }

    // Plans the one filter of @param module, with @param caseSelectivity for the CASE conjunct
    // and @param otherSelectivity for the others
    static bool plan(mlir::ModuleOp module,
                     double caseSelectivity,
                     double otherSelectivity,
                     mlir::db::DBStagePlanner::FilterStages& stages) {
        llvm::SmallVector<mlir::db::FilterOp> filters = collect<mlir::db::FilterOp>(module);
        if (filters.size() != 1) {
            return false;
        }

        const auto selectivityOf = [caseSelectivity, otherSelectivity](mlir::Value predicate) {
            return predicate.getDefiningOp<mlir::db::LazyCase>() ? caseSelectivity : otherSelectivity;
        };

        const mlir::db::DBWrittenOrder writtenOrder;
        mlir::db::DBStagePlanner planner(&writtenOrder);

        return planner.plan(filters.front(), selectivityOf, stages);
    }

    mlir::MLIRContext _context;
};

// MATCH (s)-->(t) WHERE s.age > 10 AND CASE WHEN s:Founder THEN t.age > 3 ELSE false END
// RETURN s, with the branch reading t from above the CASE
const char* const branchReadingAHopColumn = R"mlir(
func.func @main() {
  %a = db.scan_nodes() : !db.column<!storage.node_id>
  %s, %e, %et, %t = db.get_out_edges(%a, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %ten = db.constant(10 : i64)
  %three = db.constant(3 : i64)
  %no = db.constant(false)
  %sAge = db.get_node_properties(%s, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %older = db.gt %sAge, %ten : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  %labels = db.get_node_label_set(%s) : (!db.column<!storage.node_id>) -> !db.column<!storage.labelset_id>
  %founder = db.check_label_constraint(%labels, ["Founder"]) {nullable} : (!db.column<!storage.labelset_id>) -> !db.column<!storage.bool>
  %case = db.lazy_case({%founder}) {
  ^bb0(%founderIn: !db.column<!storage.bool>):
    db.case_yield %founderIn : !db.column<!storage.bool>
  }, {
  ^bb0(%founderIn: !db.column<!storage.bool>):
    %tAge = db.get_node_properties(%t, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
    %tOlder = db.gt %tAge, %three : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
    db.case_yield %tOlder : !db.column<!storage.bool>
  }, {
  ^bb0(%founderIn: !db.column<!storage.bool>):
    db.case_yield %no : !db.column<i1>
  } : (!db.column<!storage.bool>) -> !db.column<!storage.nullable<i1>>
  %mask = db.and %older, %case : (!db.column<!storage.bool>, !db.column<!storage.nullable<i1>>) -> !db.column<!storage.bool>
  %sf = db.filter(%mask, {%s}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>
  db.output(%sf) : !db.column<!storage.node_id>
  return
}
)mlir";

TEST_F(StagePlannerRegionReadsTest, carriesAColumnABranchReadsAcrossTheStageFilter) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(branchReadingAHopColumn);
    ASSERT_TRUE(module);

    mlir::db::DBStagePlanner::FilterStages stages;
    ASSERT_TRUE(plan(*module, 0.99, 0.01, stages));
    ASSERT_EQ(stages._conjuncts.size(), 2u);
    ASSERT_TRUE(stages._conjuncts.back().getDefiningOp<mlir::db::LazyCase>());

    llvm::SmallVector<mlir::db::GetOutEdges> hops = collect<mlir::db::GetOutEdges>(*module);
    ASSERT_EQ(hops.size(), 1u);

    const mlir::Value hopTarget = hops.front()->getResult(3);
    EXPECT_TRUE(llvm::is_contained(stages._carried, hopTarget));
}

// The same CASE, with t.age read above the CASE and read by its branch alone
const char* const branchReadingAPropertyOfTheHop = R"mlir(
func.func @main() {
  %a = db.scan_nodes() : !db.column<!storage.node_id>
  %s, %e, %et, %t = db.get_out_edges(%a, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %ten = db.constant(10 : i64)
  %three = db.constant(3 : i64)
  %no = db.constant(false)
  %sAge = db.get_node_properties(%s, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %older = db.gt %sAge, %ten : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  %labels = db.get_node_label_set(%s) : (!db.column<!storage.node_id>) -> !db.column<!storage.labelset_id>
  %founder = db.check_label_constraint(%labels, ["Founder"]) {nullable} : (!db.column<!storage.labelset_id>) -> !db.column<!storage.bool>
  %tAge = db.get_node_properties(%t, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %case = db.lazy_case({%founder}) {
  ^bb0(%founderIn: !db.column<!storage.bool>):
    db.case_yield %founderIn : !db.column<!storage.bool>
  }, {
  ^bb0(%founderIn: !db.column<!storage.bool>):
    %tOlder = db.gt %tAge, %three : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
    db.case_yield %tOlder : !db.column<!storage.bool>
  }, {
  ^bb0(%founderIn: !db.column<!storage.bool>):
    db.case_yield %no : !db.column<i1>
  } : (!db.column<!storage.bool>) -> !db.column<!storage.nullable<i1>>
  %mask = db.and %older, %case : (!db.column<!storage.bool>, !db.column<!storage.nullable<i1>>) -> !db.column<!storage.bool>
  %sf = db.filter(%mask, {%s}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>
  db.output(%sf) : !db.column<!storage.node_id>
  return
}
)mlir";

// Nothing but the branch reads t.age, so the stage computing the CASE reads it too, on the rows
// the first stage keeps
TEST_F(StagePlannerRegionReadsTest, readsInTheCaseStageAPropertyOnlyABranchReads) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(branchReadingAPropertyOfTheHop);
    ASSERT_TRUE(module);

    mlir::db::DBStagePlanner::FilterStages stages;
    ASSERT_TRUE(plan(*module, 0.99, 0.01, stages));
    ASSERT_EQ(stages._conjuncts.size(), 2u);
    ASSERT_TRUE(stages._conjuncts.back().getDefiningOp<mlir::db::LazyCase>());

    llvm::SmallVector<mlir::db::GetNodeProperties> reads = collect<mlir::db::GetNodeProperties>(*module);
    ASSERT_EQ(reads.size(), 2u);
    mlir::Operation* const targetAgeRead = reads.back().getOperation();

    llvm::SmallVector<mlir::db::GetOutEdges> hops = collect<mlir::db::GetOutEdges>(*module);
    ASSERT_EQ(hops.size(), 1u);

    EXPECT_TRUE(llvm::is_contained(stages._moved, targetAgeRead));
    EXPECT_TRUE(llvm::is_contained(stages._carried, hops.front()->getResult(3)));
    EXPECT_FALSE(llvm::is_contained(stages._carried, targetAgeRead->getResult(0)));
}

// MATCH (a) WHERE CASE WHEN a:Founder THEN a.age > 3 ELSE a.rank > 3 END AND a.name STARTS WITH 'G'
// RETURN a
const char* const caseReadingTwoProperties = R"mlir(
func.func @main() {
  %a = db.scan_nodes() : !db.column<!storage.node_id>
  %three = db.constant(3 : i64)
  %g = db.constant("G" : !storage.string)
  %case = db.lazy_case({%a}) {
  ^bb0(%aIn: !db.column<!storage.node_id>):
    %labels = db.get_node_label_set(%aIn) : (!db.column<!storage.node_id>) -> !db.column<!storage.labelset_id>
    %founder = db.check_label_constraint(%labels, ["Founder"]) {nullable} : (!db.column<!storage.labelset_id>) -> !db.column<!storage.bool>
    db.case_yield %founder : !db.column<!storage.bool>
  }, {
  ^bb0(%aIn: !db.column<!storage.node_id>):
    %age = db.get_node_properties(%aIn, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
    %older = db.gt %age, %three : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
    db.case_yield %older : !db.column<!storage.bool>
  }, {
  ^bb0(%aIn: !db.column<!storage.node_id>):
    %rank = db.get_node_properties(%aIn, "rank") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
    %higher = db.gt %rank, %three : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
    db.case_yield %higher : !db.column<!storage.bool>
  } : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i1>>
  %name = db.get_node_properties(%a, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  %initial = db.starts_with %name, %g : (!db.column<!storage.nullable<!storage.string>>, !db.column<!storage.string>) -> !db.column<!storage.bool>
  %mask = db.and %case, %initial : (!db.column<!storage.nullable<i1>>, !db.column<!storage.bool>) -> !db.column<!storage.bool>
  %af = db.filter(%mask, {%a}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>
  db.output(%af) : !db.column<!storage.node_id>
  return
}
)mlir";

// The CASE reads two properties and a label set on every row, the STARTS WITH one property: on
// an equal share of the rows kept, the STARTS WITH runs first
TEST_F(StagePlannerRegionReadsTest, ranksACaseByWhatItsBranchesCompute) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(caseReadingTwoProperties);
    ASSERT_TRUE(module);

    mlir::db::DBStagePlanner::FilterStages stages;
    ASSERT_TRUE(plan(*module, 0.5, 0.5, stages));
    ASSERT_EQ(stages._conjuncts.size(), 2u);

    EXPECT_TRUE(stages._conjuncts.front().getDefiningOp<mlir::db::StartsWithOp>());
    EXPECT_TRUE(stages._conjuncts.back().getDefiningOp<mlir::db::LazyCase>());
}
