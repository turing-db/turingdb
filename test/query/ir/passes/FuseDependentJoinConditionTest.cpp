#include <gtest/gtest.h>

#include <stddef.h>

#include <string>
#include <string_view>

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

constexpr std::string_view NODE = "!db.column<!storage.node_id>";
constexpr std::string_view INT = "!db.column<!storage.nullable<i64>>";
constexpr std::string_view FLAG = "!db.column<!storage.nullable<i1>>";
constexpr std::string_view BOOL = "!db.column<!storage.bool>";

// The boardings of a leg of the journey query, as form_dependent_factors leaves them: each
// row's station joined to its departures, carrying the row's origin and its window. The results
// are the station, the first stop, fixed, start, end and depart, then %o, %after and %before.
// AFTER_THE_JOIN stands for the ops of a case.
constexpr std::string_view BOARDINGS = R"mlir(
func.func @main() {
  %two = db.constant(2 : i64)
  %f = db.dependent_factor {
  ^bb0(%k: NODE):
    %from, %edge, %type, %first = db.get_out_edges_by_type_and_label(%k, ["WED"], ["MODE"], {}) : (NODE) -> (NODE, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, NODE)
    %labels = db.get_node_label_set(%first) : (NODE) -> !db.column<!storage.labelset_id>
    %isFixed = db.check_label_constraint(%labels, ["FIXED"]) {nullable} : (!db.column<!storage.labelset_id>) -> BOOL
    %startOfFirst = db.get_node_properties(%first, "start") : (NODE) -> INT
    %endOfFirst = db.get_node_properties(%first, "end") : (NODE) -> INT
    %departOfFirst = db.get_node_properties(%first, "depart") : (NODE) -> INT
    db.yield %from, %first, %isFixed, %startOfFirst, %endOfFirst, %departOfFirst : NODE, NODE, BOOL, INT, INT, INT
  }
  %n = db.scan_nodes() : NODE
  %origin, %e0, %t0, %station = db.get_out_edges(%n, {}) : (NODE) -> (NODE, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, NODE)
  %afterOfOrigin = db.get_node_properties(%origin, "after") : (NODE) -> INT
  %beforeOfOrigin = db.get_node_properties(%origin, "before") : (NODE) -> INT
  %key, %first, %fixed, %start, %end, %depart, %o, %after, %before = db.dependent_join(%f, %station, {%origin, %afterOfOrigin, %beforeOfOrigin}) : (!db.dependent_factor, NODE, NODE, INT, INT) -> (NODE, NODE, BOOL, INT, INT, INT, NODE, INT, INT)
AFTER_THE_JOIN
  return
}
)mlir";

// The window of the journey query's WHERE: a FIXED link is open while the row's window meets
// its own, a train boards at a departure inside the row's window
constexpr std::string_view WINDOW_FILTER = R"mlir(
  %window = db.lazy_case({%after, %before, %fixed, %start, %end, %depart}) {
  ^bb0(%a: INT, %b: INT, %x: BOOL, %s: INT, %e: INT, %d: INT):
    db.case_yield %x : BOOL
  }, {
  ^bb0(%a: INT, %b: INT, %x: BOOL, %s: INT, %e: INT, %d: INT):
    %opens = db.gt %b, %s : (INT, INT) -> BOOL
    %closes = db.lt %a, %e : (INT, INT) -> BOOL
    %overlaps = db.and %opens, %closes : (BOOL, BOOL) -> BOOL
    db.case_yield %overlaps : BOOL
  }, {
  ^bb0(%a: INT, %b: INT, %x: BOOL, %s: INT, %e: INT, %d: INT):
    %late = db.gte %b, %d : (INT, INT) -> BOOL
    %early = db.gte %d, %a : (INT, INT) -> BOOL
    %within = db.and %late, %early : (BOOL, BOOL) -> BOOL
    db.case_yield %within : BOOL
  } : (INT, INT, BOOL, INT, INT, INT) -> FLAG
  %kept:2 = db.filter(%window, {%first, %o}) : (FLAG, NODE, NODE) -> (NODE, NODE)
  db.output(%kept#0, %kept#1) names ["first", "o"] : NODE, NODE
)mlir";

constexpr std::string_view TWO_FILTERS = R"mlir(
  %early = db.gte %depart, %after : (INT, INT) -> BOOL
  %notEarly:4 = db.filter(%early, {%first, %o, %depart, %before}) : (BOOL, NODE, NODE, INT, INT) -> (NODE, NODE, INT, INT)
  %late = db.gte %notEarly#3, %notEarly#2 : (INT, INT) -> BOOL
  %kept:2 = db.filter(%late, {%notEarly#0, %notEarly#1}) : (BOOL, NODE, NODE) -> (NODE, NODE)
  db.output(%kept#0, %kept#1) names ["first", "o"] : NODE, NODE
)mlir";

constexpr std::string_view RAISING_FILTER = R"mlir(
  %half = db.div %two, %depart : (!db.column<i64>, INT) -> INT
  %early = db.gte %half, %after : (INT, INT) -> BOOL
  %kept:2 = db.filter(%early, {%first, %o}) : (BOOL, NODE, NODE) -> (NODE, NODE)
  db.output(%kept#0, %kept#1) names ["first", "o"] : NODE, NODE
)mlir";

// The count reads every pair the join makes, the filter's rows some of them
constexpr std::string_view FILTER_BESIDE_A_COUNT = R"mlir(
  %pairs = db.count(%first) : (NODE) -> !db.column<ui64>
  %early = db.gte %depart, %after : (INT, INT) -> BOOL
  %kept:2 = db.filter(%early, {%first, %o}) : (BOOL, NODE, NODE) -> (NODE, NODE)
  db.output(%kept#0, %kept#1, %pairs) names ["first", "o", "pairs"] : NODE, NODE, !db.column<ui64>
)mlir";

constexpr std::string_view FILTER_ON_THE_KEY = R"mlir(
  %elsewhere = db.neq %first, %key : (NODE, NODE) -> BOOL
  %kept:2 = db.filter(%elsewhere, {%first, %o}) : (BOOL, NODE, NODE) -> (NODE, NODE)
  db.output(%kept#0, %kept#1) names ["first", "o"] : NODE, NODE
)mlir";

// The filter cuts a column computed from the pairs, which the output reads
constexpr std::string_view FILTER_CUTTING_A_COMPUTED_COLUMN = R"mlir(
  %wait = db.gte %start, %before : (INT, INT) -> BOOL
  %early = db.gte %depart, %after : (INT, INT) -> BOOL
  %kept:3 = db.filter(%early, {%first, %o, %wait}) : (BOOL, NODE, NODE, BOOL) -> (NODE, NODE, BOOL)
  db.output(%kept#0, %kept#1, %kept#2) names ["first", "o", "wait"] : NODE, NODE, BOOL
)mlir";

void replaceAll(std::string& text, std::string_view from, std::string_view to) {
    for (size_t position = text.find(from); position != std::string::npos; position = text.find(from, position + to.size())) {
        text.replace(position, from.size(), to);
    }
}

}

// fuse_dependent_join_condition moves a filter over the pairs of a db.dependent_join into the
// join's condition, so that the join tests a pair before it writes it.
class FuseDependentJoinConditionTest : public ::testing::Test {
protected:
    FuseDependentJoinConditionTest() {
        _context.getOrLoadDialect<mlir::func::FuncDialect>();
        _context.getOrLoadDialect<mlir::storage::Storage>();
        _context.getOrLoadDialect<mlir::db::DB>();
    }

    void fuse(std::string_view afterTheJoin, mlir::OwningOpRef<mlir::ModuleOp>& module) {
        std::string program(BOARDINGS);
        replaceAll(program, "AFTER_THE_JOIN", afterTheJoin);
        replaceAll(program, "NODE", NODE);
        replaceAll(program, "INT", INT);
        replaceAll(program, "FLAG", FLAG);
        replaceAll(program, "BOOL", BOOL);

        module = mlir::parseSourceString<mlir::ModuleOp>(program, mlir::ParserConfig(&_context));
        ASSERT_TRUE(module) << program;

        mlir::PassManager passManager(&_context);
        passManager.addPass(mlir::db::createFuseDependentJoinCondition());
        ASSERT_TRUE(mlir::succeeded(passManager.run(*module)));
        ASSERT_TRUE(mlir::succeeded(mlir::verify(*module))) << print(*module);
    }

    static std::string print(mlir::ModuleOp module) {
        std::string text;
        llvm::raw_string_ostream stream(text);
        module.print(stream);
        return text;
    }

    static mlir::db::DependentJoin joinOf(mlir::ModuleOp module) {
        return collect<mlir::db::DependentJoin>(module).front();
    }

    template <typename OpType>
    static size_t countInConditions(mlir::ModuleOp module) {
        size_t count = 0;
        module.walk([&count](OpType op) {
            if (op->template getParentOfType<mlir::db::DependentJoin>()) {
                count++;
            }
        });
        return count;
    }

    db::IRContext _context;
};

TEST_F(FuseDependentJoinConditionTest, movesTheWindowOfALegIntoItsJoin) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    fuse(WINDOW_FILTER, module);

    EXPECT_EQ(countOps<mlir::db::FilterOp>(*module), 0u) << print(*module);
    EXPECT_EQ(countOps<mlir::db::LazyCase>(*module), 1u);
    EXPECT_EQ(countInConditions<mlir::db::LazyCase>(*module), 1u);
    EXPECT_TRUE(joinOf(*module).getConditionYield());
}

TEST_F(FuseDependentJoinConditionTest, readsTheRowThroughConditionColumnsAndCarriesWhatIsStillRead) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    fuse(WINDOW_FILTER, module);

    mlir::db::DependentJoin join = joinOf(*module);
    ASSERT_EQ(join.getConditionColumns().size(), 2u) << print(*module);
    EXPECT_TRUE(join.getConditionColumns()[0].getDefiningOp<mlir::db::GetNodeProperties>());
    EXPECT_TRUE(join.getConditionColumns()[1].getDefiningOp<mlir::db::GetNodeProperties>());

    ASSERT_EQ(join.getColumnsToCarry().size(), 1u) << print(*module);
    EXPECT_TRUE(join.getColumnsToCarry()[0].getDefiningOp<mlir::db::GetOutEdges>());
}

TEST_F(FuseDependentJoinConditionTest, handsItsPairsToTheOpsThatReadTheFilter) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    fuse(WINDOW_FILTER, module);

    mlir::db::Output output = collect<mlir::db::Output>(*module).front();
    mlir::db::DependentJoin join = joinOf(*module);

    EXPECT_EQ(output.getColumns()[0], join.getFactorResults()[0]) << print(*module);
    EXPECT_EQ(output.getColumns()[1], join.getCarriedResults()[0]);
}

TEST_F(FuseDependentJoinConditionTest, joinsTwoFiltersIntoOneCondition) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    fuse(TWO_FILTERS, module);

    EXPECT_EQ(countOps<mlir::db::FilterOp>(*module), 0u) << print(*module);
    EXPECT_EQ(countInConditions<mlir::db::GteOp>(*module), 2u);
    EXPECT_EQ(countInConditions<mlir::db::AndOp>(*module), 1u);

    mlir::db::DependentJoin join = joinOf(*module);
    EXPECT_EQ(join.getConditionColumns().size(), 2u);
    EXPECT_EQ(join.getColumnsToCarry().size(), 1u);
}

TEST_F(FuseDependentJoinConditionTest, leavesAFilterWhoseTestMayRaise) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    fuse(RAISING_FILTER, module);

    EXPECT_EQ(countOps<mlir::db::FilterOp>(*module), 1u) << print(*module);
    EXPECT_FALSE(joinOf(*module).getConditionYield());
    EXPECT_EQ(joinOf(*module).getColumnsToCarry().size(), 3u);
}

TEST_F(FuseDependentJoinConditionTest, leavesAFilterWhenAnotherOpReadsEveryPair) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    fuse(FILTER_BESIDE_A_COUNT, module);

    EXPECT_EQ(countOps<mlir::db::FilterOp>(*module), 1u) << print(*module);
    EXPECT_FALSE(joinOf(*module).getConditionYield());
}

TEST_F(FuseDependentJoinConditionTest, readsTheKeyOfAPairAsAConditionColumn) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    fuse(FILTER_ON_THE_KEY, module);

    EXPECT_EQ(countOps<mlir::db::FilterOp>(*module), 0u) << print(*module);

    mlir::db::DependentJoin join = joinOf(*module);
    ASSERT_EQ(join.getConditionColumns().size(), 1u);
    EXPECT_EQ(join.getConditionColumns()[0], join.getKeys()[0]);
}

TEST_F(FuseDependentJoinConditionTest, leavesOutsideAColumnTheFilterCut) {
    mlir::OwningOpRef<mlir::ModuleOp> module;
    fuse(FILTER_CUTTING_A_COMPUTED_COLUMN, module);

    EXPECT_EQ(countOps<mlir::db::FilterOp>(*module), 0u) << print(*module);
    EXPECT_EQ(countOps<mlir::db::GteOp>(*module), 2u);
    EXPECT_EQ(countInConditions<mlir::db::GteOp>(*module), 1u);

    mlir::db::DependentJoin join = joinOf(*module);
    EXPECT_EQ(join.getConditionColumns().size(), 1u);
    EXPECT_EQ(join.getColumnsToCarry().size(), 2u);
}
