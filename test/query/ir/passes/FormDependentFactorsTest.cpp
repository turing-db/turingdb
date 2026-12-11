#include <gtest/gtest.h>

#include <stddef.h>

#include <memory>
#include <string>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/IR/OwningOpRef.h"
#include "mlir/IR/Verifier.h"
#include "mlir/Parser/Parser.h"
#include "mlir/Pass/PassManager.h"
#include "llvm/Support/raw_ostream.h"

#include "DBDialect.h"
#include "DBOps.h"
#include "DBPasses.h"
#include "IRContext.h"
#include "StorageDialect.h"

#include "IRTestOps.h"

using namespace turing::test;

namespace {

// A WED hop as the legs of the journey query hold it, after EXPLAIN (around
// form_dependent_factors): the window's CASE reads the row's after and before, which no op past
// the filter reads, and the factor's start and depart in its branches. Its third branch halves
// by depart, which can raise.
const char* const boardingProgram = R"mlir(
func.func @main() {
  %two = db.constant(2 : i64)
  %n = db.scan_nodes() : !db.column<!storage.node_id>
  %o, %e0, %t0, %station = db.get_out_edges(%n, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %after = db.get_node_properties(%o, "after") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %before = db.get_node_properties(%o, "before") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %from, %edge, %type, %first, %o1, %after1, %before1 = db.get_out_edges_by_type_and_label(%station, ["WED"], ["MODE"], {%o, %after, %before}) : (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>)
  %labels = db.get_node_label_set(%first) : (!db.column<!storage.node_id>) -> !db.column<!storage.labelset_id>
  %fixed = db.check_label_constraint(%labels, ["FIXED"]) {nullable} : (!db.column<!storage.labelset_id>) -> !db.column<!storage.bool>
  %window = db.lazy_case({%after1, %before1, %first, %fixed}) {
  ^bb0(%a: !db.column<!storage.nullable<i64>>, %b: !db.column<!storage.nullable<i64>>, %f: !db.column<!storage.node_id>, %x: !db.column<!storage.bool>):
    db.case_yield %x : !db.column<!storage.bool>
  }, {
  ^bb0(%a: !db.column<!storage.nullable<i64>>, %b: !db.column<!storage.nullable<i64>>, %f: !db.column<!storage.node_id>, %x: !db.column<!storage.bool>):
    %start = db.get_node_properties(%f, "start") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
    %opens = db.gt %b, %start : (!db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>
    db.case_yield %opens : !db.column<!storage.bool>
  }, {
  ^bb0(%a: !db.column<!storage.nullable<i64>>, %b: !db.column<!storage.nullable<i64>>, %f: !db.column<!storage.node_id>, %x: !db.column<!storage.bool>):
    %depart = db.get_node_properties(%f, "depart") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
    %half = db.div %two, %depart : (!db.column<i64>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.nullable<i64>>
    %late = db.gte %b, %depart : (!db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>
    %early = db.gte %half, %a : (!db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>
    %within = db.and %late, %early : (!db.column<!storage.bool>, !db.column<!storage.bool>) -> !db.column<!storage.bool>
    db.case_yield %within : !db.column<!storage.bool>
  } : (!db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>, !db.column<!storage.node_id>, !db.column<!storage.bool>) -> !db.column<!storage.nullable<i1>>
  %kept:2 = db.filter(%window, {%first, %o1}) : (!db.column<!storage.nullable<i1>>, !db.column<!storage.node_id>, !db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>)
  db.output(%kept#0, %kept#1) names ["first", "o"] : !db.column<!storage.node_id>, !db.column<!storage.node_id>
  return
}
)mlir";

// The walk of a leg from its first stop, with its filters and its NOT EXISTS. The row's d and
// interchanges reach the output unchanged, its arrival does not: a filter reading the first
// two joins the factor and keys it on them, an op reading the arrival stays outside. The labels
// of the first stop come in as a column of the row, and are read again from the key.
const char* const rideProgram = R"mlir(
func.func @main() {
  %n = db.scan_nodes() : !db.column<!storage.node_id>
  %d, %e0, %t0, %first = db.get_out_edges(%n, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %interchanges = db.get_node_properties(%d, "interchanges") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.list<!storage.any>>>
  %arrival = db.get_node_properties(%d, "arrival") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %labels = db.get_node_label_set(%first) : (!db.column<!storage.node_id>) -> !db.column<!storage.labelset_id>
  %seed, %last, %walked, %d1, %int1, %arr1, %lab1 = db.explore_paths(%first, {%d, %interchanges, %arrival, %labels}) forward hops 0 to 3 edge_types ["NEXT"] : (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.list<!storage.any>>>, !db.column<!storage.nullable<i64>>, !db.column<!storage.labelset_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.path_ref>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.list<!storage.any>>>, !db.column<!storage.nullable<i64>>, !db.column<!storage.labelset_id>)
  %last1, %arrive, %arriveType, %inter, %d2, %int2, %arr2, %lab2, %seed1, %walked1 = db.get_out_edges_by_type_and_label(%last, ["ARRIVE"], ["STATION"], {%d1, %int1, %arr1, %lab1, %seed, %walked}) : (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.list<!storage.any>>>, !db.column<!storage.nullable<i64>>, !db.column<!storage.labelset_id>, !db.column<!storage.node_id>, !db.column<!storage.path_ref>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.list<!storage.any>>>, !db.column<!storage.nullable<i64>>, !db.column<!storage.labelset_id>, !db.column<!storage.node_id>, !db.column<!storage.path_ref>)
  %crs = db.get_node_properties(%inter, "crs") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  %isInterchange = db.in %crs, %int2 : (!db.column<!storage.nullable<!storage.string>>, !db.column<!storage.nullable<!storage.list<!storage.any>>>) -> !db.column<!storage.bool>
  %a:9 = db.filter(%isInterchange, {%last1, %arrive, %inter, %d2, %int2, %arr2, %lab2, %seed1, %walked1}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.list<!storage.any>>>, !db.column<!storage.nullable<i64>>, !db.column<!storage.labelset_id>, !db.column<!storage.node_id>, !db.column<!storage.path_ref>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.list<!storage.any>>>, !db.column<!storage.nullable<i64>>, !db.column<!storage.labelset_id>, !db.column<!storage.node_id>, !db.column<!storage.path_ref>)
  %fixed = db.check_label_constraint(%a#6, ["FIXED"]) {nullable} : (!db.column<!storage.labelset_id>) -> !db.column<!storage.bool>
  %depart = db.get_node_properties(%a#7, "depart") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %time = db.get_edge_properties(%a#1, "time") : (!db.column<!storage.edge_id>) -> !db.column<!storage.nullable<i64>>
  %leftBefore = db.lt %depart, %time : (!db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>
  %inOrder = db.or %fixed, %leftBefore : (!db.column<!storage.bool>, !db.column<!storage.bool>) -> !db.column<!storage.bool>
  %b:8 = db.filter(%inOrder, {%a#0, %a#1, %a#2, %a#3, %a#4, %a#5, %a#7, %a#8}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.list<!storage.any>>>, !db.column<!storage.nullable<i64>>, !db.column<!storage.node_id>, !db.column<!storage.path_ref>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.list<!storage.any>>>, !db.column<!storage.nullable<i64>>, !db.column<!storage.node_id>, !db.column<!storage.path_ref>)
  %reaches = db.exists_subquery(%b#3, %b#0) carries_scope {
  ^bb0(%dIn: !db.column<!storage.node_id>, %lastIn: !db.column<!storage.node_id>, %tag: !db.column<ui64>):
    %w0, %w1, %w2, %w3, %w4 = db.explore_paths(%lastIn, {%dIn, %tag}) forward hops 2 to 20 edge_types ["NEXT", "ARRIVE"] end_column 0 : (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<ui64>) -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.path_ref>, !db.column<!storage.node_id>, !db.column<ui64>)
    db.exists_yield %w4, {}
  } : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> !db.column<!storage.bool>
  %getsOff = db.not %reaches : (!db.column<!storage.bool>) -> !db.column<!storage.bool>
  %c:8 = db.filter(%getsOff, {%b#0, %b#1, %b#2, %b#3, %b#4, %b#5, %b#6, %b#7}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.list<!storage.any>>>, !db.column<!storage.nullable<i64>>, !db.column<!storage.node_id>, !db.column<!storage.path_ref>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.list<!storage.any>>>, !db.column<!storage.nullable<i64>>, !db.column<!storage.node_id>, !db.column<!storage.path_ref>)
  %leg = db.make_path(%c#6, %c#7, %c#1, %c#2) : (!db.column<!storage.node_id>, !db.column<!storage.path_ref>, !db.column<!storage.edge_id>, !db.column<!storage.node_id>) -> !db.column<!storage.path>
  %start = db.get_node_properties(%c#6, "start") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %later = db.gt %start, %c#5 : (!db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>
  %arrived = db.eq %c#2, %c#3 : (!db.column<!storage.node_id>, !db.column<!storage.node_id>) -> !db.column<!storage.bool>
  %nodes = db.path_elements(%leg) kind nodes : (!db.column<!storage.path>) -> !db.column<!storage.nullable<!storage.list<!storage.node_id>>>
  db.output(%c#3, %c#4, %c#2, %arrived, %nodes, %later) names ["d", "interchanges", "inter", "arrived", "nodes", "later"] : !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.list<!storage.any>>>, !db.column<!storage.node_id>, !db.column<!storage.bool>, !db.column<!storage.nullable<!storage.list<!storage.node_id>>>, !db.column<!storage.bool>
  return
}
)mlir";

// A hop from the nodes of a scan, each once, whose key cannot repeat
const char* const distinctSourceProgram = R"mlir(
func.func @main() {
  %n = db.scan_nodes() : !db.column<!storage.node_id>
  %s, %e, %t, %m = db.get_out_edges(%n, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %name = db.get_node_properties(%m, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
  db.output(%s, %name) names ["n", "name"] : !db.column<!storage.node_id>, !db.column<!storage.nullable<!storage.string>>
  return
}
)mlir";

// A second hop whose filter follows an op that reads a column of the row, the age, and may
// raise: the op divides by it. The filter would move above that op inside the factor, so it
// stays where it is, and the factor ends before it.
const char* const raisingProgram = R"mlir(
func.func @main() {
  %n = db.scan_nodes() : !db.column<!storage.node_id>
  %s, %e, %t, %m = db.get_out_edges(%n, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %age = db.get_node_properties(%s, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %m2, %e2, %t2, %o, %age2 = db.get_out_edges(%m, {%age}) : (!db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>)
  %rank = db.get_node_properties(%o, "rank") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %share = db.div %rank, %age2 : (!db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.nullable<i64>>
  %french = db.get_node_properties(%o, "isFrench") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i1>>
  %kept:2 = db.filter(%french, {%o, %share}) : (!db.column<!storage.nullable<i1>>, !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>) -> (!db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>)
  db.output(%kept#0, %kept#1) names ["o", "share"] : !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>
  return
}
)mlir";

// MATCH (n)-->(m)-->(p)-->(q) RETURN count(q): the hops after the first only expand the rows of
// a node that can repeat, and computing them again costs less than storing and gathering them
const char* const hopsAloneProgram = R"mlir(
func.func @main() {
  %n = db.scan_nodes() : !db.column<!storage.node_id>
  %n1, %e1, %t1, %m = db.get_out_edges(%n, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %m1, %e2, %t2, %p = db.get_out_edges(%m, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %p1, %e3, %t3, %q = db.get_out_edges(%p, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %count = db.count(%q) : (!db.column<!storage.node_id>) -> !db.column<ui64>
  db.output(%count) names ["count"] : !db.column<ui64>
  return
}
)mlir";

// MATCH (n)-->(m)-->(p)-->(q)-->(r) WHERE p.age > 30 RETURN count(r): the second hop and the
// test of where it lands are worth a table, the two hops after them are not
const char* const trailingHopsProgram = R"mlir(
func.func @main() {
  %thirty = db.constant(30 : i64)
  %n = db.scan_nodes() : !db.column<!storage.node_id>
  %n1, %e1, %t1, %m = db.get_out_edges(%n, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %m1, %e2, %t2, %p = db.get_out_edges(%m, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %age = db.get_node_properties(%p, "age") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>
  %older = db.gt %age, %thirty : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>
  %kept = db.filter(%older, {%p}) : (!db.column<!storage.bool>, !db.column<!storage.node_id>) -> !db.column<!storage.node_id>
  %p1, %e3, %t3, %q = db.get_out_edges(%kept, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %q1, %e4, %t4, %r = db.get_out_edges(%q, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)
  %count = db.count(%r) : (!db.column<!storage.node_id>) -> !db.column<ui64>
  db.output(%count) names ["count"] : !db.column<ui64>
  return
}
)mlir";

}

// form_dependent_factors over the shapes of a leg of the journey query. It takes from a hop or a
// walk every op that reads only what derives from the key, constants and parameters, joins the
// rows to that factor, and leaves outside the ops that read another column of the row.
class FormDependentFactorsTest : public ::testing::Test {
protected:
    FormDependentFactorsTest() {
        _context.getOrLoadDialect<mlir::func::FuncDialect>();
        _context.getOrLoadDialect<mlir::storage::Storage>();
        _context.getOrLoadDialect<mlir::db::DB>();
    }

    void formFactors(const char* programText, mlir::OwningOpRef<mlir::ModuleOp>& module) {
        module = mlir::parseSourceString<mlir::ModuleOp>(programText, mlir::ParserConfig(&_context));
        ASSERT_TRUE(module);

        const mlir::db::DBPassContext passContext;
        mlir::PassManager passManager(&_context);
        passManager.addPass(mlir::db::createFormDependentFactors(&passContext));
        ASSERT_TRUE(mlir::succeeded(passManager.run(*module)));
        ASSERT_TRUE(mlir::succeeded(mlir::verify(*module))) << print(*module);
    }

    static std::string print(mlir::ModuleOp module) {
        std::string text;
        llvm::raw_string_ostream stream(text);
        module.print(stream);
        return text;
    }

    // The ops of one kind inside the factors of @param module, and outside them
    template <typename OpType>
    static size_t countInFactors(mlir::ModuleOp module) {
        size_t count = 0;
        module.walk([&count](OpType op) {
            if (op->template getParentOfType<mlir::db::DependentFactor>()) {
                count++;
            }
        });
        return count;
    }

    template <typename OpType>
    static size_t countOutsideFactors(mlir::ModuleOp module) {
        return countOps<OpType>(module) - countInFactors<OpType>(module);
    }

    // The property names read inside the factors of @param module
    static std::string readsInFactors(mlir::ModuleOp module) {
        std::string names;
        module.walk([&names](mlir::db::GetNodeProperties read) {
            if (read->getParentOfType<mlir::db::DependentFactor>()) {
                names += read.getProperty().str() + " ";
            }
        });
        return names;
    }

    db::IRContext _context;
};

TEST_F(FormDependentFactorsTest, keysTheWedHopOnItsStationAlone) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    formFactors(boardingProgram, module);

    llvm::SmallVector<mlir::db::DependentJoin> joins = collect<mlir::db::DependentJoin>(*module);
    ASSERT_EQ(joins.size(), 1u) << print(*module);
    EXPECT_EQ(joins.front().getKeys().size(), 1u);
    EXPECT_EQ(joins.front().getColumnsToCarry().size(), 3u);

    EXPECT_EQ(countInFactors<mlir::db::GetOutEdgesByTypeAndLabel>(*module), 1u);
    EXPECT_EQ(countInFactors<mlir::db::GetNodeLabelSet>(*module), 1u);
    EXPECT_EQ(countInFactors<mlir::db::CheckLabelConstraint>(*module), 1u);
}

TEST_F(FormDependentFactorsTest, leavesOutsideAFilterReadingBothSides) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    formFactors(boardingProgram, module);

    EXPECT_EQ(countOutsideFactors<mlir::db::LazyCase>(*module), 1u) << print(*module);
    EXPECT_EQ(countOutsideFactors<mlir::db::FilterOp>(*module), 1u);
    EXPECT_EQ(countInFactors<mlir::db::FilterOp>(*module), 0u);
}

TEST_F(FormDependentFactorsTest, movesInTheReadsOfACaseBranch) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    formFactors(boardingProgram, module);

    EXPECT_EQ(readsInFactors(*module), "start depart ") << print(*module);
    EXPECT_EQ(countOutsideFactors<mlir::db::GetNodeProperties>(*module), 2u);
}

TEST_F(FormDependentFactorsTest, leavesInItsBranchAnOpThatCanRaise) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    formFactors(boardingProgram, module);

    EXPECT_EQ(countInFactors<mlir::db::DivOp>(*module), 0u) << print(*module);
    EXPECT_EQ(countOutsideFactors<mlir::db::DivOp>(*module), 1u);
}

TEST_F(FormDependentFactorsTest, takesTheWalkWithItsFiltersAndNotExists) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    formFactors(rideProgram, module);

    llvm::SmallVector<mlir::db::DependentJoin> joins = collect<mlir::db::DependentJoin>(*module);
    ASSERT_EQ(joins.size(), 1u) << print(*module);
    EXPECT_EQ(joins.front().getKeys().size(), 3u);
    EXPECT_EQ(joins.front().getColumnsToCarry().size(), 1u);

    EXPECT_EQ(countInFactors<mlir::db::ExplorePaths>(*module), 2u) << print(*module);
    EXPECT_EQ(countInFactors<mlir::db::GetOutEdgesByTypeAndLabel>(*module), 1u);
    EXPECT_EQ(countInFactors<mlir::db::FilterOp>(*module), 3u);
    EXPECT_EQ(countInFactors<mlir::db::ExistsSubquery>(*module), 1u);
    EXPECT_EQ(countInFactors<mlir::db::MakePath>(*module), 1u);
    EXPECT_EQ(countInFactors<mlir::db::PathElements>(*module), 1u);
    EXPECT_EQ(countInFactors<mlir::db::EqOp>(*module), 1u);
    EXPECT_EQ(countOutsideFactors<mlir::db::FilterOp>(*module), 0u);
}

TEST_F(FormDependentFactorsTest, readsTheLabelsOfTheKeyAgain) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    formFactors(rideProgram, module);

    EXPECT_EQ(countInFactors<mlir::db::GetNodeLabelSet>(*module), 1u) << print(*module);
    EXPECT_EQ(countInFactors<mlir::db::CheckLabelConstraint>(*module), 1u);
}

TEST_F(FormDependentFactorsTest, leavesOutsideAnOpReadingAColumnTheRowsDoNotHandOn) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    formFactors(rideProgram, module);

    EXPECT_EQ(countOutsideFactors<mlir::db::GtOp>(*module), 1u) << print(*module);
    EXPECT_EQ(countInFactors<mlir::db::GtOp>(*module), 0u);
}

TEST_F(FormDependentFactorsTest, formsNoFactorOverAKeyThatCannotRepeat) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    formFactors(distinctSourceProgram, module);

    EXPECT_EQ(countOps<mlir::db::DependentFactor>(*module), 0u) << print(*module);
}

TEST_F(FormDependentFactorsTest, endsTheFactorBeforeAFilterBehindAnOpThatCanRaise) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    formFactors(raisingProgram, module);

    ASSERT_EQ(countOps<mlir::db::DependentFactor>(*module), 1u) << print(*module);
    EXPECT_EQ(countOutsideFactors<mlir::db::DivOp>(*module), 1u);
    EXPECT_EQ(countOutsideFactors<mlir::db::FilterOp>(*module), 1u);
    EXPECT_EQ(countInFactors<mlir::db::GetOutEdges>(*module), 1u);
}

TEST_F(FormDependentFactorsTest, formsNoFactorOverHopsAlone) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    formFactors(hopsAloneProgram, module);

    EXPECT_EQ(countOps<mlir::db::DependentFactor>(*module), 0u) << print(*module);
    EXPECT_EQ(countOps<mlir::db::GetOutEdges>(*module), 3u);
}

TEST_F(FormDependentFactorsTest, leavesOutsideTheHopsAfterACostlyHead) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    formFactors(trailingHopsProgram, module);

    ASSERT_EQ(countOps<mlir::db::DependentFactor>(*module), 1u) << print(*module);
    EXPECT_EQ(countInFactors<mlir::db::GetOutEdges>(*module), 1u) << print(*module);
    EXPECT_EQ(countInFactors<mlir::db::FilterOp>(*module), 1u);
    EXPECT_EQ(countOutsideFactors<mlir::db::GetOutEdges>(*module), 3u);
}
