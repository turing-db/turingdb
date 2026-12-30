#include <gtest/gtest.h>

#include <memory>
#include <utility>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/IR/OwningOpRef.h"
#include "mlir/IR/Verifier.h"
#include "mlir/Parser/Parser.h"
#include "mlir/Pass/PassManager.h"
#include "llvm/ADT/SmallVector.h"

#include "DBDialect.h"
#include "DBOps.h"
#include "DBPasses.h"
#include "IRContext.h"
#include "StorageDialect.h"

#include "IRTestOps.h"

using namespace turing::test;

// A CASE, a coalesce or a list op computes its value from the row alone when every op its body
// holds does, so each pass moving or rebuilding a row computation takes one like any comparison
class RegionOpsInRowConesTest : public ::testing::Test {
protected:
    RegionOpsInRowConesTest() {
        _context.getOrLoadDialect<mlir::func::FuncDialect>();
        _context.getOrLoadDialect<mlir::storage::Storage>();
        _context.getOrLoadDialect<mlir::db::DB>();
    }

    mlir::OwningOpRef<mlir::ModuleOp> parse(const char* programText) {
        return mlir::parseSourceString<mlir::ModuleOp>(programText, mlir::ParserConfig(&_context));
    }

    bool runPass(mlir::ModuleOp module, std::unique_ptr<mlir::Pass> pass) {
        mlir::PassManager passManager(&_context);
        passManager.addPass(std::move(pass));

        return mlir::succeeded(passManager.run(module)) && mlir::succeeded(mlir::verify(module));
    }

    db::IRContext _context;
    mlir::db::DBPassContext _passContext;
};

// MATCH (n:Person) WHERE n.hasPhD WITH n WHERE CASE WHEN n.age > 30 THEN n.isFrench ELSE false END
// RETURN n
const char* const caseFilterOverAFilter = R"mlir(
func.func @main() {
  %n = db.scan_nodes_by_label(["Person"]) : !db.column<!storage.node_id>
  %phd = db.get_node_properties(%n, "hasPhD") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i1>>
  %phds = db.filter(%phd, {%n}) : (!db.column<!storage.nullable<i1>>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>
  %thirty = db.constant(30 : i64)
  %no = db.constant(false)
  %case = db.lazy_case({%phds}) {
  ^bb0(%nIn: !db.column<!storage.node_id>):
    %age = db.get_node_properties(%nIn, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
    %older = db.gt %age, %thirty : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
    db.case_yield %older : !db.column<!storage.bool>
  }, {
  ^bb0(%nIn: !db.column<!storage.node_id>):
    %french = db.get_node_properties(%nIn, "isFrench") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i1>>
    db.case_yield %french : !db.column<!storage.nullable<i1>>
  }, {
  ^bb0(%nIn: !db.column<!storage.node_id>):
    db.case_yield %no : !db.column<i1>
  } : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i1>>
  %frenchPhds = db.filter(%case, {%phds}) : (!db.column<!storage.nullable<i1>>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>
  db.output(%frenchPhds) : !db.column<!storage.node_id>
  return
}
)mlir";

TEST_F(RegionOpsInRowConesTest, mergesACaseFilterIntoTheFilterBelow) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(caseFilterOverAFilter);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPass(*module, mlir::db::createMergeFilters()));

    llvm::SmallVector<mlir::db::FilterOp> filters = collect<mlir::db::FilterOp>(*module);
    ASSERT_EQ(filters.size(), 1u);
    mlir::db::FilterOp filter = filters.front();

    mlir::db::AndOp conjunction = filter.getMask().getDefiningOp<mlir::db::AndOp>();
    ASSERT_TRUE(conjunction);
    EXPECT_TRUE(conjunction.getRhs().getDefiningOp<mlir::db::LazyCase>());
    EXPECT_TRUE(filter.getColumnsToFilter().front().getDefiningOp<mlir::db::ScanNodesByLabel>());
}

// MATCH (n:Person) WHERE n.hasPhD WITH n WHERE any(y IN range(1, 50000) WHERE y < n.age) RETURN n
const char* const listPredicateFilterOverAFilter = R"mlir(
func.func @main() {
  %n = db.scan_nodes_by_label(["Person"]) : !db.column<!storage.node_id>
  %phd = db.get_node_properties(%n, "hasPhD") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i1>>
  %phds = db.filter(%phd, {%n}) : (!db.column<!storage.nullable<i1>>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>
  %one = db.constant(1 : i64)
  %many = db.constant(50000 : i64)
  %ys = db.range(%one, %many) : (!db.column<i64>, !db.column<i64>) -> !db.column<!storage.list<i64>>
  %ok = db.list_predicate(%ys, {%phds}) kind any {
  ^bb0(%y: !db.column<none>, %tag: !db.column<ui64>, %nIn: !db.column<!storage.node_id>):
    %age = db.get_node_properties(%nIn, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
    %below = db.lt %y, %age : (!db.column<none>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>
    db.comprehension_yield tag %tag, %below : !db.column<!storage.bool>
  } : (!db.column<!storage.list<i64>>, !db.column<!storage.node_id>) -> !db.column<!storage.bool>
  %kept = db.filter(%ok, {%phds}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>
  db.output(%kept) : !db.column<!storage.node_id>
  return
}
)mlir";

TEST_F(RegionOpsInRowConesTest, mergesAListPredicateFilterIntoTheFilterBelow) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(listPredicateFilterOverAFilter);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPass(*module, mlir::db::createMergeFilters()));

    llvm::SmallVector<mlir::db::FilterOp> filters = collect<mlir::db::FilterOp>(*module);
    ASSERT_EQ(filters.size(), 1u);
    mlir::db::FilterOp filter = filters.front();

    mlir::db::AndOp conjunction = filter.getMask().getDefiningOp<mlir::db::AndOp>();
    ASSERT_TRUE(conjunction);
    EXPECT_TRUE(conjunction.getRhs().getDefiningOp<mlir::db::ListPredicate>());
    EXPECT_TRUE(filter.getColumnsToFilter().front().getDefiningOp<mlir::db::ScanNodesByLabel>());
}

// MATCH (a:Person), (b:Interest) WHERE CASE WHEN a.hasPhD THEN a.isFrench ELSE false END
// RETURN a, b
const char* const caseFilterOverOneFactor = R"mlir(
func.func @main() {
  %p:2 = db.cross_product factor {
    %a = db.scan_nodes_by_label(["Person"]) : !db.column<!storage.node_id>
    db.yield %a : !db.column<!storage.node_id>
  } factor {
    %b = db.scan_nodes_by_label(["Interest"]) : !db.column<!storage.node_id>
    db.yield %b : !db.column<!storage.node_id>
  }
  %phd = db.get_node_properties(%p#0, "hasPhD") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i1>>
  %no = db.constant(false)
  %case = db.lazy_case({%p#0, %phd}) {
  ^bb0(%aIn: !db.column<!storage.node_id>, %phdIn: !db.column<!storage.nullable<i1>>):
    db.case_yield %phdIn : !db.column<!storage.nullable<i1>>
  }, {
  ^bb0(%aIn: !db.column<!storage.node_id>, %phdIn: !db.column<!storage.nullable<i1>>):
    %french = db.get_node_properties(%aIn, "isFrench") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i1>>
    db.case_yield %french : !db.column<!storage.nullable<i1>>
  }, {
  ^bb0(%aIn: !db.column<!storage.node_id>, %phdIn: !db.column<!storage.nullable<i1>>):
    db.case_yield %no : !db.column<i1>
  } : (!db.column<!storage.node_id>, !db.column<!storage.nullable<i1>>) -> !db.column<!storage.nullable<i1>>
  %af, %bf = db.filter(%case, {%p#0, %p#1}) : (!db.column<!storage.nullable<i1>>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%af, %bf) : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

TEST_F(RegionOpsInRowConesTest, placesACaseFilterInTheFactorItReads) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(caseFilterOverOneFactor);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPass(*module, mlir::db::createPlaceInFactors()));

    llvm::SmallVector<mlir::db::FilterOp> filters = collect<mlir::db::FilterOp>(*module);
    ASSERT_EQ(filters.size(), 1u);
    EXPECT_TRUE(filters.front()->getParentOfType<mlir::db::CrossProduct>());

    llvm::SmallVector<mlir::db::LazyCase> cases = collect<mlir::db::LazyCase>(*module);
    ASSERT_EQ(cases.size(), 1u);
    EXPECT_TRUE(cases.front()->getParentOfType<mlir::db::CrossProduct>());
}

// MATCH (a:Person), (b:Interest) WHERE any(y IN [30, 32] WHERE y = a.age) RETURN a, b, with the
// predicate's body reading a from above it
const char* const listPredicateReadingOneFactor = R"mlir(
func.func @main() {
  %p:2 = db.cross_product factor {
    %a = db.scan_nodes_by_label(["Person"]) : !db.column<!storage.node_id>
    db.yield %a : !db.column<!storage.node_id>
  } factor {
    %b = db.scan_nodes_by_label(["Interest"]) : !db.column<!storage.node_id>
    db.yield %b : !db.column<!storage.node_id>
  }
  %ys = db.constant([30, 32])
  %ok = db.list_predicate(%ys, {}) kind any {
  ^bb0(%y: !db.column<none>, %tag: !db.column<ui64>):
    %age = db.get_node_properties(%p#0, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
    %eq = db.eq %y, %age : (!db.column<none>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>
    db.comprehension_yield tag %tag, %eq : !db.column<!storage.bool>
  } : (!db.column<!storage.list<i64>>) -> !db.column<!storage.bool>
  %af, %bf = db.filter(%ok, {%p#0, %p#1}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%af, %bf) : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

TEST_F(RegionOpsInRowConesTest, placesAListPredicateFilterWhoseBodyReadsTheFactorFromAbove) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(listPredicateReadingOneFactor);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPass(*module, mlir::db::createPlaceInFactors()));

    llvm::SmallVector<mlir::db::FilterOp> filters = collect<mlir::db::FilterOp>(*module);
    ASSERT_EQ(filters.size(), 1u);
    EXPECT_TRUE(filters.front()->getParentOfType<mlir::db::CrossProduct>());

    llvm::SmallVector<mlir::db::ListPredicate> predicates = collect<mlir::db::ListPredicate>(*module);
    ASSERT_EQ(predicates.size(), 1u);
    EXPECT_TRUE(predicates.front()->getParentOfType<mlir::db::CrossProduct>());
}

// MATCH (a:Person), (b:Interest) UNWIND CASE WHEN a.hasPhD THEN [1, 2] ELSE [3] END AS x
// RETURN x, a, b
const char* const unwindOfACaseOverOneFactor = R"mlir(
func.func @main() {
  %p:2 = db.cross_product factor {
    %a = db.scan_nodes_by_label(["Person"]) : !db.column<!storage.node_id>
    db.yield %a : !db.column<!storage.node_id>
  } factor {
    %b = db.scan_nodes_by_label(["Interest"]) : !db.column<!storage.node_id>
    db.yield %b : !db.column<!storage.node_id>
  }
  %phd = db.get_node_properties(%p#0, "hasPhD") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i1>>
  %one = db.constant(1 : i64)
  %two = db.constant(2 : i64)
  %three = db.constant(3 : i64)
  %case = db.lazy_case({%phd}) {
  ^bb0(%phdIn: !db.column<!storage.nullable<i1>>):
    db.case_yield %phdIn : !db.column<!storage.nullable<i1>>
  }, {
  ^bb0(%phdIn: !db.column<!storage.nullable<i1>>):
    %both = db.make_list(%one, %two) : (!db.column<i64>, !db.column<i64>) -> !db.column<!storage.list<i64>>
    db.case_yield %both : !db.column<!storage.list<i64>>
  }, {
  ^bb0(%phdIn: !db.column<!storage.nullable<i1>>):
    %single = db.make_list(%three) : (!db.column<i64>) -> !db.column<!storage.list<i64>>
    db.case_yield %single : !db.column<!storage.list<i64>>
  } : (!db.column<!storage.nullable<i1>>) -> !db.column<!storage.nullable<!storage.list<i64>>>
  %x, %au, %bu = db.unwind(%case, {%p#0, %p#1}) : (!db.column<!storage.nullable<!storage.list<i64>>>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<none>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%x, %au, %bu) : !db.column<none>, !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

TEST_F(RegionOpsInRowConesTest, placesAnUnwindOfACaseInTheFactorItReads) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(unwindOfACaseOverOneFactor);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPass(*module, mlir::db::createPlaceInFactors()));

    llvm::SmallVector<mlir::db::Unwind> unwinds = collect<mlir::db::Unwind>(*module);
    ASSERT_EQ(unwinds.size(), 1u);
    EXPECT_TRUE(unwinds.front()->getParentOfType<mlir::db::CrossProduct>());

    llvm::SmallVector<mlir::db::LazyCase> cases = collect<mlir::db::LazyCase>(*module);
    ASSERT_EQ(cases.size(), 1u);
    EXPECT_TRUE(cases.front()->getParentOfType<mlir::db::CrossProduct>());
}

// MATCH (n), (m) WHERE CASE WHEN n.hasPhD THEN n.name ELSE 'nobody' END = m.name RETURN n, m
const char* const caseJoinKey = R"mlir(
func.func @main() {
  %p:2 = db.cross_product factor {
    %n = db.scan_nodes() : !db.column<!storage.node_id>
    db.yield %n : !db.column<!storage.node_id>
  } factor {
    %m = db.scan_nodes() : !db.column<!storage.node_id>
    db.yield %m : !db.column<!storage.node_id>
  }
  %phd = db.get_node_properties(%p#0, "hasPhD") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i1>>
  %nobody = db.constant("nobody" : !storage.string)
  %key = db.lazy_case({%p#0, %phd}) {
  ^bb0(%nIn: !db.column<!storage.node_id>, %phdIn: !db.column<!storage.nullable<i1>>):
    db.case_yield %phdIn : !db.column<!storage.nullable<i1>>
  }, {
  ^bb0(%nIn: !db.column<!storage.node_id>, %phdIn: !db.column<!storage.nullable<i1>>):
    %name = db.get_node_properties(%nIn, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
    db.case_yield %name : !db.column<!storage.nullable<!storage.string>>
  }, {
  ^bb0(%nIn: !db.column<!storage.node_id>, %phdIn: !db.column<!storage.nullable<i1>>):
    db.case_yield %nobody : !db.column<!storage.string>
  } : (!db.column<!storage.node_id>, !db.column<!storage.nullable<i1>>) -> !db.column<!storage.nullable<!storage.string>>
  %mName = db.get_node_properties(%p#1, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  %eq = db.eq %key, %mName : (!db.column<!storage.nullable<!storage.string>>, !db.column<!storage.nullable<!storage.string>>) -> !db.column<!storage.bool>
  %n, %m = db.filter(%eq, {%p#0, %p#1}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%n, %m) : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

TEST_F(RegionOpsInRowConesTest, joinsOnACaseKey) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(caseJoinKey);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPass(*module, mlir::db::createFuseHashJoin(&_passContext)));

    EXPECT_EQ(countOps<mlir::db::HashJoin>(*module), 1u);
    EXPECT_EQ(countOps<mlir::db::CrossProduct>(*module), 0u);
}

// MATCH (a:Person) MATCH (b) WHERE b = a AND CASE WHEN a.hasPhD THEN a.isFrench ELSE false END
// RETURN a, b
const char* const wholeScanBoundBesideACase = R"mlir(
func.func @main() {
  %p:2 = db.cross_product factor {
    %a = db.scan_nodes_by_label(["Person"]) : !db.column<!storage.node_id>
    db.yield %a : !db.column<!storage.node_id>
  } factor {
    %b = db.scan_nodes() : !db.column<!storage.node_id>
    db.yield %b : !db.column<!storage.node_id>
  }
  %same = db.eq %p#1, %p#0 : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> !db.column<!storage.bool>
  %no = db.constant(false)
  %case = db.lazy_case({%p#0}) {
  ^bb0(%aIn: !db.column<!storage.node_id>):
    %phd = db.get_node_properties(%aIn, "hasPhD") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i1>>
    db.case_yield %phd : !db.column<!storage.nullable<i1>>
  }, {
  ^bb0(%aIn: !db.column<!storage.node_id>):
    %french = db.get_node_properties(%aIn, "isFrench") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i1>>
    db.case_yield %french : !db.column<!storage.nullable<i1>>
  }, {
  ^bb0(%aIn: !db.column<!storage.node_id>):
    db.case_yield %no : !db.column<i1>
  } : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i1>>
  %mask = db.and %same, %case : (!db.column<!storage.bool>, !db.column<!storage.nullable<i1>>) -> !db.column<!storage.bool>
  %af, %bf = db.filter(%mask, {%p#0, %p#1}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%af, %bf) : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

// The fetch takes the equality and rebuilds the CASE over the fetched rows
TEST_F(RegionOpsInRowConesTest, fetchesTheNodesAnEqualityBindsBesideACase) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(wholeScanBoundBesideACase);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPass(*module, mlir::db::createFuseFetchNodes()));

    EXPECT_EQ(countOps<mlir::db::FetchNodes>(*module), 1u);
    EXPECT_EQ(countOps<mlir::db::ScanNodes>(*module), 0u);
    EXPECT_EQ(countOps<mlir::db::LazyCase>(*module), 1u);
}

// MATCH (a)-[:KNOWS_WELL]->(b) WHERE CASE WHEN b.hasPhD THEN b.isFrench ELSE false END RETURN a, b
const char* const typedHopBesideACase = R"mlir(
func.func @main() {
  %a = db.scan_nodes() : !db.column<!storage.node_id>
  %s, %e, %et, %t = db.get_out_edges(%a, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %knows = db.check_edge_type_constraint(%et, ["KNOWS_WELL"]) : (!db.column<!storage.edge_type_id>) -> !db.column<!storage.bool>
  %no = db.constant(false)
  %case = db.lazy_case({%t}) {
  ^bb0(%tIn: !db.column<!storage.node_id>):
    %phd = db.get_node_properties(%tIn, "hasPhD") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i1>>
    db.case_yield %phd : !db.column<!storage.nullable<i1>>
  }, {
  ^bb0(%tIn: !db.column<!storage.node_id>):
    %french = db.get_node_properties(%tIn, "isFrench") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i1>>
    db.case_yield %french : !db.column<!storage.nullable<i1>>
  }, {
  ^bb0(%tIn: !db.column<!storage.node_id>):
    db.case_yield %no : !db.column<i1>
  } : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i1>>
  %mask = db.and %knows, %case : (!db.column<!storage.bool>, !db.column<!storage.nullable<i1>>) -> !db.column<!storage.bool>
  %sf, %ef, %etf, %tf = db.filter(%mask, {%s, %e, %et, %t}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  db.output(%sf, %tf) : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

TEST_F(RegionOpsInRowConesTest, fusesATypedHopWhoseTargetACaseReads) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(typedHopBesideACase);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPass(*module, mlir::db::createFuseEdgesByType()));

    EXPECT_EQ(countOps<mlir::db::GetOutEdgesByType>(*module), 1u);
    EXPECT_EQ(countOps<mlir::db::GetOutEdges>(*module), 0u);
}

// MATCH (a)-[:KNOWS_WELL]->(b) WHERE any(y IN [30, 32] WHERE y = b.age) RETURN a, b, with the
// predicate's body reading b from above it
const char* const typedHopBesideAListPredicateReadingTheTarget = R"mlir(
func.func @main() {
  %a = db.scan_nodes() : !db.column<!storage.node_id>
  %s, %e, %et, %t = db.get_out_edges(%a, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %knows = db.check_edge_type_constraint(%et, ["KNOWS_WELL"]) : (!db.column<!storage.edge_type_id>) -> !db.column<!storage.bool>
  %ys = db.constant([30, 32])
  %ok = db.list_predicate(%ys, {}) kind any {
  ^bb0(%y: !db.column<none>, %tag: !db.column<ui64>):
    %age = db.get_node_properties(%t, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
    %eq = db.eq %y, %age : (!db.column<none>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>
    db.comprehension_yield tag %tag, %eq : !db.column<!storage.bool>
  } : (!db.column<!storage.list<i64>>) -> !db.column<!storage.bool>
  %mask = db.and %knows, %ok : (!db.column<!storage.bool>, !db.column<!storage.bool>) -> !db.column<!storage.bool>
  %sf, %ef, %etf, %tf = db.filter(%mask, {%s, %e, %et, %t}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  db.output(%sf, %tf) : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

// The predicate is rebuilt over the target of the typed hop
TEST_F(RegionOpsInRowConesTest, fusesATypedHopWhoseTargetAListPredicateReadsFromAbove) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(typedHopBesideAListPredicateReadingTheTarget);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPass(*module, mlir::db::createFuseEdgesByType()));

    llvm::SmallVector<mlir::db::GetOutEdgesByType> hops = collect<mlir::db::GetOutEdgesByType>(*module);
    ASSERT_EQ(hops.size(), 1u);
    EXPECT_EQ(countOps<mlir::db::GetOutEdges>(*module), 0u);

    llvm::SmallVector<mlir::db::GetNodeProperties> ages = collect<mlir::db::GetNodeProperties>(*module);
    ASSERT_EQ(ages.size(), 1u);
    EXPECT_EQ(ages.front().getInputNodes().getDefiningOp(), hops.front().getOperation());
}

// MATCH (n) WHERE n.age = 32 AND coalesce(n.isFrench, false) RETURN n
const char* const propertyEqualityBesideACoalesce = R"mlir(
func.func @main() {
  %n = db.scan_nodes() : !db.column<!storage.node_id>
  %age = db.get_node_properties(%n, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %k = db.constant(32 : i64)
  %thirtyTwo = db.eq %age, %k : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  %french = db.get_node_properties(%n, "isFrench") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i1>>
  %frenchOrNot = db.coalesce({%french}) {
  ^bb0(%frenchIn: !db.column<!storage.nullable<i1>>):
    db.case_yield %frenchIn : !db.column<!storage.nullable<i1>>
  }, {
  ^bb0(%frenchIn: !db.column<!storage.nullable<i1>>):
    %no = db.constant(false)
    db.case_yield %no : !db.column<i1>
  } : (!db.column<!storage.nullable<i1>>) -> !db.column<!storage.nullable<i1>>
  %mask = db.and %thirtyTwo, %frenchOrNot : (!db.column<!storage.bool>, !db.column<!storage.nullable<i1>>) -> !db.column<!storage.bool>
  %nf = db.filter(%mask, {%n}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>
  db.output(%nf) : !db.column<!storage.node_id>
  return
}
)mlir";

TEST_F(RegionOpsInRowConesTest, fusesAPropertyEqualityAndRebuildsTheCoalesceOverTheFusedScan) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(propertyEqualityBesideACoalesce);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPass(*module, mlir::db::createFuseScanByPropertyValue()));

    llvm::SmallVector<mlir::db::ScanNodesByPropertyValue> scans = collect<mlir::db::ScanNodesByPropertyValue>(*module);
    ASSERT_EQ(scans.size(), 1u);
    EXPECT_EQ(countOps<mlir::db::ScanNodes>(*module), 0u);

    llvm::SmallVector<mlir::db::Coalesce> coalesces = collect<mlir::db::Coalesce>(*module);
    ASSERT_EQ(coalesces.size(), 1u);
}

// MATCH (s:Person {name: 'Remy'}) WITH s MATCH (x)-[:INTERESTED_IN]->(i)
// WHERE x = s AND CASE WHEN i:Exotic THEN i.isReal ELSE true END RETURN i.name,
// with the CASE filter placed in the factor of the pattern
const char* const seedEqualityOverAPatternHoldingACase = R"mlir(
func.func @main() {
  %remy = db.constant("Remy" : !storage.string)
  %p:3 = db.cross_product factor {
    %s = db.scan_nodes_by_label(["Person"]) : !db.column<!storage.node_id>
    %name = db.get_node_properties(%s, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
    %isRemy = db.eq %name, %remy : (!db.column<!storage.nullable<!storage.string>>, !db.column<!storage.string>) -> !db.column<!storage.bool>
    %sf = db.filter(%isRemy, {%s}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>
    db.yield %sf : !db.column<!storage.node_id>
  } factor {
    %x = db.scan_nodes() : !db.column<!storage.node_id>
    %xs, %e, %et, %i = db.get_out_edges(%x, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
    %interested = db.check_edge_type_constraint(%et, ["INTERESTED_IN"]) : (!db.column<!storage.edge_type_id>) -> !db.column<!storage.bool>
    %xf, %if = db.filter(%interested, {%xs, %i}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
    %labels = db.get_node_label_set(%if) : (!db.column<!storage.node_id>) -> !db.column<!storage.labelset_id>
    %exotic = db.check_label_constraint(%labels, ["Exotic"]) {nullable} : (!db.column<!storage.labelset_id>) -> !db.column<!storage.bool>
    %case = db.lazy_case({%if, %exotic}) {
    ^bb0(%iIn: !db.column<!storage.node_id>, %exoticIn: !db.column<!storage.bool>):
      db.case_yield %exoticIn : !db.column<!storage.bool>
    }, {
    ^bb0(%iIn: !db.column<!storage.node_id>, %exoticIn: !db.column<!storage.bool>):
      %real = db.get_node_properties(%iIn, "isReal") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i1>>
      db.case_yield %real : !db.column<!storage.nullable<i1>>
    }, {
    ^bb0(%iIn: !db.column<!storage.node_id>, %exoticIn: !db.column<!storage.bool>):
      %yes = db.constant(true)
      db.case_yield %yes : !db.column<i1>
    } : (!db.column<!storage.node_id>, !db.column<!storage.bool>) -> !db.column<!storage.nullable<i1>>
    %xc, %ic = db.filter(%case, {%xf, %if}) : (!db.column<!storage.nullable<i1>>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
    db.yield %xc, %ic : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  }
  %same = db.eq %p#1, %p#0 : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> !db.column<!storage.bool>
  %interest = db.filter(%same, {%p#2}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>
  %interestName = db.get_node_properties(%interest, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  db.output(%interestName) : !db.column<!storage.nullable<!storage.string>>
  return
}
)mlir";

// The pattern of x is walked out from the people named Remy, its CASE filter rebuilt over the
// interests the walk reaches, rather than every node scanned to be checked against them
TEST_F(RegionOpsInRowConesTest, reRootsAPatternHoldingACaseAtTheSeed) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(seedEqualityOverAPatternHoldingACase);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPass(*module, mlir::db::createRerootPatternAtSeed()));

    EXPECT_EQ(countOps<mlir::db::CrossProduct>(*module), 0u);
    EXPECT_EQ(countOps<mlir::db::ScanNodes>(*module), 0u);
    EXPECT_EQ(countOps<mlir::db::ScanNodesByLabel>(*module), 1u);
    EXPECT_EQ(countOps<mlir::db::LazyCase>(*module), 1u);
}

// MATCH (a:Person), (b:Interest) UNWIND [y IN [1, 2] | a.age] AS x RETURN x, a, b, with the
// comprehension's body reading a from above it
const char* const unwindOfAComprehensionReadingOneFactor = R"mlir(
func.func @main() {
  %p:2 = db.cross_product factor {
    %a = db.scan_nodes_by_label(["Person"]) : !db.column<!storage.node_id>
    db.yield %a : !db.column<!storage.node_id>
  } factor {
    %b = db.scan_nodes_by_label(["Interest"]) : !db.column<!storage.node_id>
    db.yield %b : !db.column<!storage.node_id>
  }
  %ys = db.constant([1, 2])
  %ages = db.list_comprehension(%ys, {}) {
  ^bb0(%y: !db.column<none>, %tag: !db.column<ui64>):
    %age = db.get_node_properties(%p#0, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
    db.comprehension_yield tag %tag, %age : !db.column<!storage.nullable<i64>>
  } : (!db.column<!storage.list<i64>>) -> !db.column<!storage.list<!storage.any>>
  %x, %au, %bu = db.unwind(%ages, {%p#0, %p#1}) : (!db.column<!storage.list<!storage.any>>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<none>, !db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%x, %au, %bu) : !db.column<none>, !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

TEST_F(RegionOpsInRowConesTest, placesAnUnwindOfAComprehensionWhoseBodyReadsTheFactorFromAbove) {
    const mlir::OwningOpRef<mlir::ModuleOp> module = parse(unwindOfAComprehensionReadingOneFactor);
    ASSERT_TRUE(module);
    ASSERT_TRUE(runPass(*module, mlir::db::createPlaceInFactors()));

    llvm::SmallVector<mlir::db::Unwind> unwinds = collect<mlir::db::Unwind>(*module);
    ASSERT_EQ(unwinds.size(), 1u);
    EXPECT_TRUE(unwinds.front()->getParentOfType<mlir::db::CrossProduct>());

    llvm::SmallVector<mlir::db::ListComprehension> comprehensions = collect<mlir::db::ListComprehension>(*module);
    ASSERT_EQ(comprehensions.size(), 1u);
    EXPECT_TRUE(comprehensions.front()->getParentOfType<mlir::db::CrossProduct>());
}
