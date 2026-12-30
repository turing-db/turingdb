#include <gtest/gtest.h>

#include <string>

#include "llvm/Support/raw_ostream.h"
#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/Parser/Parser.h"

#include "DBDialect.h"
#include "IRContext.h"
#include "NLDialect.h"
#include "StorageDialect.h"

namespace {

// The op under test is written in generic form, so a program parses whatever the op's
// custom format is, and the custom printer writes the first text the test reads back.
class OptionalOperandFormatTest : public ::testing::Test {
protected:
    OptionalOperandFormatTest() {
        _context.getOrLoadDialect<mlir::func::FuncDialect>();
        _context.getOrLoadDialect<mlir::storage::Storage>();
        _context.getOrLoadDialect<mlir::db::DB>();
        _context.getOrLoadDialect<mlir::nl::NL>();
    }

    mlir::OwningOpRef<mlir::ModuleOp> parse(const std::string& programText) {
        return mlir::parseSourceString<mlir::ModuleOp>(programText, mlir::ParserConfig(&_context));
    }

    static void print(mlir::ModuleOp module, std::string& text) {
        llvm::raw_string_ostream stream(text);
        module.print(stream);
    }

    void expectRoundTrips(const std::string& programText) {
        const mlir::OwningOpRef<mlir::ModuleOp> module = parse(programText);
        ASSERT_TRUE(module);

        std::string printed;
        print(module.get(), printed);

        const mlir::OwningOpRef<mlir::ModuleOp> reparsed = parse(printed);
        ASSERT_TRUE(reparsed) << printed;

        std::string reprinted;
        print(reparsed.get(), reprinted);

        EXPECT_EQ(printed, reprinted);
    }

    void expectPrints(const std::string& programText, const std::string& expected) {
        const mlir::OwningOpRef<mlir::ModuleOp> module = parse(programText);
        ASSERT_TRUE(module);

        std::string printed;
        print(module.get(), printed);

        EXPECT_NE(printed.find(expected), std::string::npos) << printed;
    }

    db::IRContext _context;
};

const std::string DB_SLICE_TYPES = R"mlir(
!lists = !db.column<!storage.list<i64>>
!integers = !db.column<i64>
!slices = !db.column<!storage.nullable<!storage.list<none>>>
)mlir";

const std::string NL_SLICE_TYPES = R"mlir(
!lists = !nl.chunk<!storage.nullable<!storage.list<i64>>>
!integers = !nl.chunk<!storage.nullable<i64>>
!slices = !nl.chunk<!storage.nullable<!storage.list<i64>>>
)mlir";

const std::string DB_RANGE_TYPES = R"mlir(
!integers = !db.column<i64>
!nodes = !db.column<!storage.node_id>
!elements = !db.column<!storage.nullable<i64>>
)mlir";

const std::string NL_RANGE_TYPES = R"mlir(
!integers = !nl.chunk<!storage.nullable<i64>>
!nodes = !nl.chunk<!storage.node_id>
!elements = !nl.iter<!nl.chunk<!storage.nullable<i64>>, !nl.chunk<!storage.node_id>>
)mlir";

// l[a..]
TEST_F(OptionalOperandFormatTest, roundTripsADBListSliceWithOnlyALowerBound) {
    expectRoundTrips(DB_SLICE_TYPES + R"mlir(
func.func @main(%list: !lists, %from: !integers) {
  %slice = "db.list_slice"(%list, %from) <{operandSegmentSizes = array<i32: 1, 1, 0>}> : (!lists, !integers) -> !slices
  return
}
)mlir");
}

// l[..b]
TEST_F(OptionalOperandFormatTest, roundTripsADBListSliceWithOnlyAnUpperBound) {
    expectRoundTrips(DB_SLICE_TYPES + R"mlir(
func.func @main(%list: !lists, %to: !integers) {
  %slice = "db.list_slice"(%list, %to) <{operandSegmentSizes = array<i32: 1, 0, 1>}> : (!lists, !integers) -> !slices
  return
}
)mlir");
}

// l[a..b]
TEST_F(OptionalOperandFormatTest, roundTripsADBListSliceWithBothBounds) {
    expectRoundTrips(DB_SLICE_TYPES + R"mlir(
func.func @main(%list: !lists, %from: !integers, %to: !integers) {
  %slice = "db.list_slice"(%list, %from, %to) <{operandSegmentSizes = array<i32: 1, 1, 1>}> : (!lists, !integers, !integers) -> !slices
  return
}
)mlir");
}

TEST_F(OptionalOperandFormatTest, roundTripsAnNLListSliceWithOnlyALowerBound) {
    expectRoundTrips(NL_SLICE_TYPES + R"mlir(
func.func @main(%list: !lists, %from: !integers) {
  %slice = "nl.list_slice"(%list, %from) <{operandSegmentSizes = array<i32: 1, 1, 0>}> : (!lists, !integers) -> !slices
  return
}
)mlir");
}

TEST_F(OptionalOperandFormatTest, roundTripsAnNLListSliceWithOnlyAnUpperBound) {
    expectRoundTrips(NL_SLICE_TYPES + R"mlir(
func.func @main(%list: !lists, %to: !integers) {
  %slice = "nl.list_slice"(%list, %to) <{operandSegmentSizes = array<i32: 1, 0, 1>}> : (!lists, !integers) -> !slices
  return
}
)mlir");
}

TEST_F(OptionalOperandFormatTest, roundTripsAnNLListSliceWithBothBounds) {
    expectRoundTrips(NL_SLICE_TYPES + R"mlir(
func.func @main(%list: !lists, %from: !integers, %to: !integers) {
  %slice = "nl.list_slice"(%list, %from, %to) <{operandSegmentSizes = array<i32: 1, 1, 1>}> : (!lists, !integers, !integers) -> !slices
  return
}
)mlir");
}

TEST_F(OptionalOperandFormatTest, writesADBListSliceBoundsInsideItsParentheses) {
    expectPrints(DB_SLICE_TYPES + R"mlir(
func.func @main(%list: !lists, %from: !integers, %to: !integers) {
  %both = db.list_slice(%list, from %from, to %to) : (!lists, !integers, !integers) -> !slices
  return
}
)mlir", "db.list_slice(%arg0, from %arg1, to %arg2)");

    expectPrints(DB_SLICE_TYPES + R"mlir(
func.func @main(%list: !lists, %from: !integers) {
  %lower = db.list_slice(%list, from %from) : (!lists, !integers) -> !slices
  return
}
)mlir", "db.list_slice(%arg0, from %arg1)");

    expectPrints(DB_SLICE_TYPES + R"mlir(
func.func @main(%list: !lists, %to: !integers) {
  %upper = db.list_slice(%list, to %to) : (!lists, !integers) -> !slices
  return
}
)mlir", "db.list_slice(%arg0, to %arg1)");
}

TEST_F(OptionalOperandFormatTest, writesAnNLListSliceBoundsInsideItsParentheses) {
    expectPrints(NL_SLICE_TYPES + R"mlir(
func.func @main(%list: !lists, %from: !integers, %to: !integers) {
  %both = nl.list_slice(%list, from %from, to %to) : (!lists, !integers, !integers) -> !slices
  return
}
)mlir", "nl.list_slice(%arg0, from %arg1, to %arg2)");

    expectPrints(NL_SLICE_TYPES + R"mlir(
func.func @main(%list: !lists, %from: !integers) {
  %lower = nl.list_slice(%list, from %from) : (!lists, !integers) -> !slices
  return
}
)mlir", "nl.list_slice(%arg0, from %arg1)");

    expectPrints(NL_SLICE_TYPES + R"mlir(
func.func @main(%list: !lists, %to: !integers) {
  %upper = nl.list_slice(%list, to %to) : (!lists, !integers) -> !slices
  return
}
)mlir", "nl.list_slice(%arg0, to %arg1)");
}

// UNWIND range(s, e, by) AS x
TEST_F(OptionalOperandFormatTest, roundTripsADBUnwindRangeWithNoBound) {
    expectRoundTrips(DB_RANGE_TYPES + R"mlir(
func.func @main(%start: !integers, %end: !integers, %step: !integers, %node: !nodes) {
  %x, %carried = "db.unwind_range"(%start, %end, %step, %node) <{operandSegmentSizes = array<i32: 1, 1, 1, 0, 0, 1>}> : (!integers, !integers, !integers, !nodes) -> (!elements, !nodes)
  return
}
)mlir");
}

// UNWIND range(s, e, by)[a..] AS x
TEST_F(OptionalOperandFormatTest, roundTripsADBUnwindRangeWithOnlyALowerBound) {
    expectRoundTrips(DB_RANGE_TYPES + R"mlir(
func.func @main(%start: !integers, %end: !integers, %step: !integers, %from: !integers) {
  %x = "db.unwind_range"(%start, %end, %step, %from) <{operandSegmentSizes = array<i32: 1, 1, 1, 1, 0, 0>}> : (!integers, !integers, !integers, !integers) -> !elements
  return
}
)mlir");
}

// UNWIND reverse(range(s, e, by)[..b]) AS x
TEST_F(OptionalOperandFormatTest, roundTripsADBUnwindRangeWithOnlyAnUpperBound) {
    expectRoundTrips(DB_RANGE_TYPES + R"mlir(
func.func @main(%start: !integers, %end: !integers, %step: !integers, %to: !integers, %node: !nodes) {
  %x, %carried = "db.unwind_range"(%start, %end, %step, %to, %node) <{operandSegmentSizes = array<i32: 1, 1, 1, 0, 1, 1>, reversed}> : (!integers, !integers, !integers, !integers, !nodes) -> (!elements, !nodes)
  return
}
)mlir");
}

// UNWIND range(s, e, by)[a..b] AS x
TEST_F(OptionalOperandFormatTest, roundTripsADBUnwindRangeWithBothBounds) {
    expectRoundTrips(DB_RANGE_TYPES + R"mlir(
func.func @main(%start: !integers, %end: !integers, %step: !integers, %from: !integers, %to: !integers) {
  %x = "db.unwind_range"(%start, %end, %step, %from, %to) <{operandSegmentSizes = array<i32: 1, 1, 1, 1, 1, 0>}> : (!integers, !integers, !integers, !integers, !integers) -> !elements
  return
}
)mlir");
}

TEST_F(OptionalOperandFormatTest, roundTripsAnNLUnwindRangeWithNoBound) {
    expectRoundTrips(NL_RANGE_TYPES + R"mlir(
func.func @main(%start: !integers, %end: !integers, %step: !integers, %node: !nodes) {
  %rows = "nl.unwind_range"(%start, %end, %step, %node) <{operandSegmentSizes = array<i32: 1, 1, 1, 0, 0, 1>}> : (!integers, !integers, !integers, !nodes) -> !elements
  return
}
)mlir");
}

TEST_F(OptionalOperandFormatTest, roundTripsAnNLUnwindRangeWithOnlyALowerBound) {
    expectRoundTrips(NL_RANGE_TYPES + R"mlir(
func.func @main(%start: !integers, %end: !integers, %step: !integers, %from: !integers, %node: !nodes) {
  %rows = "nl.unwind_range"(%start, %end, %step, %from, %node) <{operandSegmentSizes = array<i32: 1, 1, 1, 1, 0, 1>}> : (!integers, !integers, !integers, !integers, !nodes) -> !elements
  return
}
)mlir");
}

TEST_F(OptionalOperandFormatTest, roundTripsAnNLUnwindRangeWithOnlyAnUpperBound) {
    expectRoundTrips(NL_RANGE_TYPES + R"mlir(
func.func @main(%start: !integers, %end: !integers, %step: !integers, %to: !integers, %node: !nodes) {
  %rows = "nl.unwind_range"(%start, %end, %step, %to, %node) <{operandSegmentSizes = array<i32: 1, 1, 1, 0, 1, 1>, reversed}> : (!integers, !integers, !integers, !integers, !nodes) -> !elements
  return
}
)mlir");
}

TEST_F(OptionalOperandFormatTest, roundTripsAnNLUnwindRangeWithBothBounds) {
    expectRoundTrips(NL_RANGE_TYPES + R"mlir(
func.func @main(%start: !integers, %end: !integers, %step: !integers, %from: !integers, %to: !integers, %node: !nodes) {
  %rows = "nl.unwind_range"(%start, %end, %step, %from, %to, %node) <{operandSegmentSizes = array<i32: 1, 1, 1, 1, 1, 1>}> : (!integers, !integers, !integers, !integers, !integers, !nodes) -> !elements
  return
}
)mlir");
}

// RETURN [(a:Person)-->(b) | b.name]: no input column, so the yield carries no row tag
TEST_F(OptionalOperandFormatTest, roundTripsAnUntaggedComprehensionYield) {
    expectRoundTrips(R"mlir(
func.func @main() {
  %names = db.pattern_comprehension() {
    %src, %edge, %type, %tgt = db.scan_out_edges_by_label_src(["Person"]) : !db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>
    %name = db.get_node_properties(%tgt, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
    "db.comprehension_yield"(%name) : (!db.column<!storage.nullable<!storage.string>>) -> ()
  } : () -> !db.column<!storage.list<none>>
  db.output(%names) : !db.column<!storage.list<none>>
  return
}
)mlir");
}

// MATCH (p:Person) RETURN [(p)-->(b) | b.name]
TEST_F(OptionalOperandFormatTest, roundTripsATaggedComprehensionYield) {
    expectRoundTrips(R"mlir(
func.func @main() {
  %people = db.scan_nodes_by_label(["Person"]) : !db.column<!storage.node_id>
  %names = db.pattern_comprehension(%people) {
  ^bb0(%person: !db.column<!storage.node_id>, %tag: !db.column<ui64>):
    %src, %edge, %type, %tgt, %tgtTag = db.get_out_edges(%person, {%tag}) : (!db.column<!storage.node_id>, !db.column<ui64>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>, !db.column<ui64>)
    %name = db.get_node_properties(%tgt, "name") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<!storage.string>>
    "db.comprehension_yield"(%tgtTag, %name) : (!db.column<ui64>, !db.column<!storage.nullable<!storage.string>>) -> ()
  } : (!db.column<!storage.node_id>) -> !db.column<!storage.list<none>>
  db.output(%names) : !db.column<!storage.list<none>>
  return
}
)mlir");
}

}
