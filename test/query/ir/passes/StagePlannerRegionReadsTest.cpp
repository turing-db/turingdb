#include <gtest/gtest.h>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/IR/OwningOpRef.h"
#include "mlir/Parser/Parser.h"
#include "llvm/ADT/STLExtras.h"
#include "llvm/ADT/SmallVector.h"

#include "DBCostModelSettings.h"
#include "DBDialect.h"
#include "DBOps.h"
#include "DBStagePlanner.h"
#include "DBWrittenOrder.h"
#include "StorageDialect.h"

#include "IRTestOps.h"

using namespace turing::test;

// A list predicate's body may read columns from above the predicate. A stage running it after
// another stage's filter reads them on that filter's rows. A stage running a CASE pays for what
// its branches compute.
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

    // Plans the one filter of @param module, with @param bodySelectivity for the conjunct
    // computed by an op holding a body and @param otherSelectivity for the others
    static bool plan(mlir::ModuleOp module,
                     double bodySelectivity,
                     double otherSelectivity,
                     mlir::db::DBStagePlanner::FilterStages& stages) {
        llvm::SmallVector<mlir::db::FilterOp> filters = collect<mlir::db::FilterOp>(module);
        if (filters.size() != 1) {
            return false;
        }

        const auto selectivityOf = [bodySelectivity, otherSelectivity](mlir::Value predicate) {
            mlir::Operation* const def = predicate.getDefiningOp();
            return def && def->getNumRegions() > 0 ? bodySelectivity : otherSelectivity;
        };

        const mlir::db::DBWrittenOrder writtenOrder;
        const mlir::db::CostModelSettings costModel;
        mlir::db::DBStagePlanner planner(&writtenOrder, costModel);

        return planner.plan(filters.front(), selectivityOf, stages);
    }

    mlir::MLIRContext _context;
};

// MATCH (s)-->(t) WHERE s.age > 10 AND any(y IN [1, 3] WHERE y < t.age) RETURN s, with the
// predicate's body reading t from above it
const char* const bodyReadingAHopColumn = R"mlir(
func.func @main() {
  %a = db.scan_nodes() : !db.column<!storage.node_id>
  %s, %e, %et, %t = db.get_out_edges(%a, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %ten = db.constant(10 : i64)
  %ys = db.constant([1, 3])
  %sAge = db.get_node_properties(%s, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %older = db.gt %sAge, %ten : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  %ok = db.list_predicate(%ys, {}) kind any {
  ^bb0(%y: !db.column<none>, %tag: !db.column<ui64>):
    %tAge = db.get_node_properties(%t, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
    %below = db.lt %y, %tAge : (!db.column<none>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>
    db.comprehension_yield %tag, %below : !db.column<!storage.bool>
  } : (!db.column<!storage.list<i64>>) -> !db.column<!storage.bool>
  %mask = db.and %older, %ok : (!db.column<!storage.bool>, !db.column<!storage.bool>) -> !db.column<!storage.bool>
  %sf = db.filter(%mask, {%s}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>
  db.output(%sf) : !db.column<!storage.node_id>
  return
}
)mlir";

TEST_F(StagePlannerRegionReadsTest, carriesAColumnABodyReadsAcrossTheStageFilter) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(bodyReadingAHopColumn);
    ASSERT_TRUE(module);

    mlir::db::DBStagePlanner::FilterStages stages;
    ASSERT_TRUE(plan(*module, 0.99, 0.01, stages));
    ASSERT_EQ(stages._conjuncts.size(), 2u);
    ASSERT_TRUE(stages._conjuncts.back().getDefiningOp<mlir::db::ListPredicate>());

    llvm::SmallVector<mlir::db::GetOutEdges> hops = collect<mlir::db::GetOutEdges>(*module);
    ASSERT_EQ(hops.size(), 1u);

    const mlir::Value hopTarget = hops.front()->getResult(3);
    EXPECT_TRUE(llvm::is_contained(stages._carried, hopTarget));
}

// The same predicate, with t.age read above it and read by its body alone
const char* const bodyReadingAPropertyOfTheHop = R"mlir(
func.func @main() {
  %a = db.scan_nodes() : !db.column<!storage.node_id>
  %s, %e, %et, %t = db.get_out_edges(%a, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %ten = db.constant(10 : i64)
  %ys = db.constant([1, 3])
  %sAge = db.get_node_properties(%s, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %older = db.gt %sAge, %ten : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  %tAge = db.get_node_properties(%t, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %ok = db.list_predicate(%ys, {}) kind any {
  ^bb0(%y: !db.column<none>, %tag: !db.column<ui64>):
    %below = db.lt %y, %tAge : (!db.column<none>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>
    db.comprehension_yield %tag, %below : !db.column<!storage.bool>
  } : (!db.column<!storage.list<i64>>) -> !db.column<!storage.bool>
  %mask = db.and %older, %ok : (!db.column<!storage.bool>, !db.column<!storage.bool>) -> !db.column<!storage.bool>
  %sf = db.filter(%mask, {%s}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>
  db.output(%sf) : !db.column<!storage.node_id>
  return
}
)mlir";

// Nothing but the body reads t.age, so the stage computing the predicate reads it too, on the
// rows the first stage keeps
TEST_F(StagePlannerRegionReadsTest, readsInThePredicateStageAPropertyOnlyItsBodyReads) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(bodyReadingAPropertyOfTheHop);
    ASSERT_TRUE(module);

    mlir::db::DBStagePlanner::FilterStages stages;
    ASSERT_TRUE(plan(*module, 0.99, 0.01, stages));
    ASSERT_EQ(stages._conjuncts.size(), 2u);
    ASSERT_TRUE(stages._conjuncts.back().getDefiningOp<mlir::db::ListPredicate>());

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
