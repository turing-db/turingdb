#include <gtest/gtest.h>

#include <string>
#include <string_view>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/Diagnostics.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/IR/OwningOpRef.h"
#include "mlir/Parser/Parser.h"

#include "DBDialect.h"
#include "IRContext.h"
#include "NLDialect.h"
#include "StorageDialect.h"

// A db.conditional carrying its scope hands the rows in flight to each of its regions as
// arguments, and a region reads them through those alone. A branch takes their row tag too,
// and yields it back first.
class ConditionalRegionVerifierTest : public ::testing::Test {
protected:
    ConditionalRegionVerifierTest() {
        _context.getOrLoadDialect<mlir::func::FuncDialect>();
        _context.getOrLoadDialect<mlir::storage::Storage>();
        _context.getOrLoadDialect<mlir::db::DB>();
        _context.getOrLoadDialect<mlir::nl::NL>();
    }

    // A WHEN over the scanned people: @param condition and @param branch are the bodies of
    // its 2 regions, ending in their db.yield
    bool parses(std::string_view header, std::string_view condition, std::string_view branch, std::string& diagnostics) {
        const std::string program = "module {\n"
                                    "  func.func @main() {\n"
                                    "    %people = db.scan_nodes_by_label([\"Person\"]) : !db.column<!storage.node_id>\n"
                                    "    %one = db.constant(1 : i64)\n"
                                    "    %z = " + std::string(header) + "({\n"
                                    + std::string(condition) + "\n"
                                    "    }, {\n"
                                    + std::string(branch) + "\n"
                                    "    }) : " + std::string(header.find("%people") == std::string_view::npos ? "()" : "(!db.column<!storage.node_id>)")
                                    + " -> !db.column<!storage.node_id>\n"
                                    "    return\n"
                                    "  }\n"
                                    "}\n";

        diagnostics.clear();
        const mlir::ScopedDiagnosticHandler handler(&_context, [&diagnostics](mlir::Diagnostic& diagnostic) {
            diagnostics += diagnostic.str();
            diagnostics += '\n';
            return mlir::success();
        });

        const mlir::OwningOpRef<mlir::ModuleOp> module =
            mlir::parseSourceString<mlir::ModuleOp>(program, mlir::ParserConfig(&_context));

        return static_cast<bool>(module);
    }

    db::IRContext _context;
};

namespace {

constexpr std::string_view CARRIED = "db.conditional(%people) carries_scope";

constexpr std::string_view CONDITION_OVER_ITS_ARGUMENT =
    "    ^bb0(%p: !db.column<!storage.node_id>):\n"
    "      %known = db.is_not_null %p : (!db.column<!storage.node_id>) -> !db.column<!storage.bool>\n"
    "      db.yield %known : !db.column<!storage.bool>";

constexpr std::string_view BRANCH_OVER_ITS_ARGUMENT =
    "    ^bb0(%p: !db.column<!storage.node_id>, %tag: !db.column<ui64>):\n"
    "      db.yield %tag, %p : !db.column<ui64>, !db.column<!storage.node_id>";

}

TEST_F(ConditionalRegionVerifierTest, acceptsRegionsReadingTheirArguments) {
    std::string diagnostics;

    EXPECT_TRUE(parses(CARRIED, CONDITION_OVER_ITS_ARGUMENT, BRANCH_OVER_ITS_ARGUMENT, diagnostics)) << diagnostics;
}

TEST_F(ConditionalRegionVerifierTest, acceptsARegionReadingAConstantWhereItIsBound) {
    std::string diagnostics;

    const std::string_view condition =
        "    ^bb0(%p: !db.column<!storage.node_id>):\n"
        "      %age = db.get_node_properties(%p, \"age\") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>\n"
        "      %isOne = db.eq %age, %one : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>\n"
        "      db.yield %isOne : !db.column<!storage.bool>";

    EXPECT_TRUE(parses(CARRIED, condition, BRANCH_OVER_ITS_ARGUMENT, diagnostics)) << diagnostics;
}

TEST_F(ConditionalRegionVerifierTest, refusesARegionReadingRowsBoundOutside) {
    std::string diagnostics;

    const std::string_view branch =
        "    ^bb0(%p: !db.column<!storage.node_id>, %tag: !db.column<ui64>):\n"
        "      db.yield %tag, %people : !db.column<ui64>, !db.column<!storage.node_id>";

    EXPECT_FALSE(parses(CARRIED, CONDITION_OVER_ITS_ARGUMENT, branch, diagnostics));
    EXPECT_NE(diagnostics.find("reads a column of rows bound outside the op"), std::string::npos) << diagnostics;

    const std::string_view condition =
        "    ^bb0(%p: !db.column<!storage.node_id>):\n"
        "      %known = db.is_not_null %people : (!db.column<!storage.node_id>) -> !db.column<!storage.bool>\n"
        "      db.yield %known : !db.column<!storage.bool>";

    EXPECT_FALSE(parses(CARRIED, condition, BRANCH_OVER_ITS_ARGUMENT, diagnostics));
    EXPECT_NE(diagnostics.find("region 0 reads a column of rows bound outside the op"), std::string::npos) << diagnostics;
}

TEST_F(ConditionalRegionVerifierTest, refusesARegionWithoutAnArgumentPerInputColumn) {
    std::string diagnostics;

    const std::string_view branch =
        "      %none = db.constant(1 : i64)\n"
        "      db.yield %none : !db.column<i64>";

    EXPECT_FALSE(parses(CARRIED, CONDITION_OVER_ITS_ARGUMENT, branch, diagnostics));
    EXPECT_NE(diagnostics.find("each region takes one argument per input column"), std::string::npos) << diagnostics;
}

TEST_F(ConditionalRegionVerifierTest, refusesABranchWithoutItsRowTag) {
    std::string diagnostics;

    const std::string_view untagged =
        "    ^bb0(%p: !db.column<!storage.node_id>):\n"
        "      db.yield %p : !db.column<!storage.node_id>";

    EXPECT_FALSE(parses(CARRIED, CONDITION_OVER_ITS_ARGUMENT, untagged, diagnostics));
    EXPECT_NE(diagnostics.find("plus the row tag"), std::string::npos) << diagnostics;

    const std::string_view yieldingNoTag =
        "    ^bb0(%p: !db.column<!storage.node_id>, %tag: !db.column<ui64>):\n"
        "      db.yield %p : !db.column<!storage.node_id>";

    EXPECT_FALSE(parses(CARRIED, CONDITION_OVER_ITS_ARGUMENT, yieldingNoTag, diagnostics));
    EXPECT_NE(diagnostics.find("behind its row tag"), std::string::npos) << diagnostics;

    const std::string_view yieldingTheTagLast =
        "    ^bb0(%p: !db.column<!storage.node_id>, %tag: !db.column<ui64>):\n"
        "      db.yield %p, %tag : !db.column<!storage.node_id>, !db.column<ui64>";

    EXPECT_FALSE(parses(CARRIED, CONDITION_OVER_ITS_ARGUMENT, yieldingTheTagLast, diagnostics));
    EXPECT_NE(diagnostics.find("each branch must yield its row tag first"), std::string::npos) << diagnostics;
}

TEST_F(ConditionalRegionVerifierTest, refusesInputColumnsWithoutCarryingTheScope) {
    std::string diagnostics;

    EXPECT_FALSE(parses("db.conditional(%people)", CONDITION_OVER_ITS_ARGUMENT, BRANCH_OVER_ITS_ARGUMENT, diagnostics));
    EXPECT_NE(diagnostics.find("takes input columns only when it carries its scope"), std::string::npos) << diagnostics;
}
