#include <gtest/gtest.h>

#include <string>
#include <string_view>

#include "llvm/Support/raw_ostream.h"
#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/Diagnostics.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/Parser/Parser.h"

#include "IRContext.h"
#include "NLDialect.h"
#include "StorageDialect.h"

namespace {

constexpr std::string_view NODES = "!nl.chunk<!storage.list<!storage.node_id>>";
constexpr std::string_view NODE_HANDLES = "!nl.chunk<!storage.list_ref<!storage.list<!storage.node_id>>>";
constexpr std::string_view NULLABLE_NODE_HANDLES = "!nl.chunk<!storage.nullable<!storage.list_ref<!storage.list<!storage.node_id>>>>";
constexpr std::string_view INTEGER_HANDLES = "!nl.chunk<!storage.list_ref<!storage.list<i64>>>";

// nl.list_refs names lists where they are, nl.join_lists joins two named lists and
// nl.lay_out_lists hands the lists back to an op that reads their elements. An op that reads
// a value never reads a handle.
class ListHandleOpsTest : public ::testing::Test {
protected:
    ListHandleOpsTest() {
        _context.getOrLoadDialect<mlir::func::FuncDialect>();
        _context.getOrLoadDialect<mlir::storage::Storage>();
        _context.getOrLoadDialect<mlir::nl::NL>();
    }

    // The function taking @param arguments and running @param body, if it verifies
    mlir::OwningOpRef<mlir::ModuleOp> parse(std::string_view arguments, std::string_view body) {
        const mlir::ScopedDiagnosticHandler handler(&_context, [](mlir::Diagnostic&) {
            return mlir::success();
        });

        std::string text = "func.func @main(";
        text += arguments;
        text += ") {\n";
        text += body;
        text += "\n  func.return\n}\n";

        return mlir::parseSourceString<mlir::ModuleOp>(text, mlir::ParserConfig(&_context));
    }

    bool verifies(std::string_view arguments, std::string_view body) {
        return static_cast<bool>(parse(arguments, body));
    }

    // The type of the result of the op named @param opName in the function, or "" where it
    // does not verify
    std::string resultTypeOf(std::string_view arguments, std::string_view body, std::string_view opName) {
        const mlir::OwningOpRef<mlir::ModuleOp> module = parse(arguments, body);
        if (!module) {
            return "";
        }

        std::string printed;
        llvm::raw_string_ostream stream(printed);
        module.get()->walk([&stream, opName](mlir::Operation* operation) {
            if (operation->getName().getStringRef() == llvm::StringRef(opName)) {
                operation->getResult(0).getType().print(stream);
            }
        });

        return printed;
    }

    static std::string argument(std::string_view name, std::string_view type) {
        return "%" + std::string(name) + ": " + std::string(type);
    }

    static std::string arguments(std::string_view firstType, std::string_view secondType) {
        return argument("a", firstType) + ", " + argument("b", secondType);
    }

    db::IRContext _context;
};

}

TEST_F(ListHandleOpsTest, namesEachListOfAChunk) {
    EXPECT_EQ(resultTypeOf(argument("a", NODES),
                           std::string("  %h = nl.list_refs %a : ") + std::string(NODES),
                           "nl.list_refs"),
              NODE_HANDLES);

    const std::string_view nullableNodes = "!nl.chunk<!storage.nullable<!storage.list<!storage.node_id>>>";
    EXPECT_EQ(resultTypeOf(argument("a", nullableNodes),
                           std::string("  %h = nl.list_refs %a : ") + std::string(nullableNodes),
                           "nl.list_refs"),
              NULLABLE_NODE_HANDLES);
}

TEST_F(ListHandleOpsTest, namesNothingButLists) {
    EXPECT_FALSE(verifies(argument("a", "!nl.chunk<i64>"), "  %h = nl.list_refs %a : !nl.chunk<i64>"));
    EXPECT_FALSE(verifies(argument("a", NODE_HANDLES), std::string("  %h = nl.list_refs %a : ") + std::string(NODE_HANDLES)));
}

TEST_F(ListHandleOpsTest, joinsTwoHandlesIntoAHandleOfTheJoinedList) {
    const std::string sameElements = std::string("  %j = nl.join_lists %a, %b : ") + std::string(NODE_HANDLES) + ", " + std::string(NODE_HANDLES);
    EXPECT_EQ(resultTypeOf(arguments(NODE_HANDLES, NODE_HANDLES), sameElements, "nl.join_lists"), NODE_HANDLES);

    const std::string otherElements = std::string("  %j = nl.join_lists %a, %b : ") + std::string(NODE_HANDLES) + ", " + std::string(INTEGER_HANDLES);
    EXPECT_EQ(resultTypeOf(arguments(NODE_HANDLES, INTEGER_HANDLES), otherElements, "nl.join_lists"),
              "!nl.chunk<!storage.list_ref<!storage.list<!storage.any>>>");

    const std::string nullableSide = std::string("  %j = nl.join_lists %a, %b : ") + std::string(NODE_HANDLES) + ", " + std::string(NULLABLE_NODE_HANDLES);
    EXPECT_EQ(resultTypeOf(arguments(NODE_HANDLES, NULLABLE_NODE_HANDLES), nullableSide, "nl.join_lists"), NULLABLE_NODE_HANDLES);
}

TEST_F(ListHandleOpsTest, joinsNoListThatIsNotNamed) {
    const std::string plainSide = std::string("  %j = nl.join_lists %a, %b : ") + std::string(NODE_HANDLES) + ", " + std::string(NODES);
    EXPECT_FALSE(verifies(arguments(NODE_HANDLES, NODES), plainSide));
}

TEST_F(ListHandleOpsTest, laysOutTheListsHandlesName) {
    EXPECT_EQ(resultTypeOf(argument("a", NODE_HANDLES),
                           std::string("  %l = nl.lay_out_lists %a : ") + std::string(NODE_HANDLES),
                           "nl.lay_out_lists"),
              NODES);

    EXPECT_EQ(resultTypeOf(argument("a", NULLABLE_NODE_HANDLES),
                           std::string("  %l = nl.lay_out_lists %a : ") + std::string(NULLABLE_NODE_HANDLES),
                           "nl.lay_out_lists"),
              "!nl.chunk<!storage.nullable<!storage.list<!storage.node_id>>>");
}

TEST_F(ListHandleOpsTest, laysOutNothingButHandles) {
    EXPECT_FALSE(verifies(argument("a", NODES), std::string("  %l = nl.lay_out_lists %a : ") + std::string(NODES)));

    const std::string_view listsOfHandles = "!nl.chunk<!storage.list<!storage.list_ref<!storage.list<i64>>>>";
    EXPECT_FALSE(verifies(argument("a", listsOfHandles), std::string("  %l = nl.lay_out_lists %a : ") + std::string(listsOfHandles)));
}

TEST_F(ListHandleOpsTest, buildsAMapOfTheLaidOutListAndKeepsARecordOfTheHandle) {
    EXPECT_EQ(resultTypeOf(argument("a", NODE_HANDLES),
                           std::string("  %m = nl.make_map(%a) keys [\"path\"] : ") + std::string(NODE_HANDLES),
                           "nl.make_map"),
              "!nl.chunk<!storage.record<path: !storage.list<!storage.node_id>>>");

    const std::string kept = std::string("  %r = nl.keep_records(%a) keys [\"path\"] : ") + std::string(NULLABLE_NODE_HANDLES);
    EXPECT_EQ(resultTypeOf(argument("a", NULLABLE_NODE_HANDLES), kept, "nl.keep_records"),
              "!nl.chunk<!storage.record_ref<!storage.record<path: !storage.nullable<!storage.list_ref<!storage.list<!storage.node_id>>>>>>");

    const std::string_view records = "!nl.chunk<!storage.record_ref<!storage.record<path: !storage.nullable<!storage.list_ref<!storage.list<!storage.node_id>>>>>>";
    const std::string field = std::string("  %p = nl.record_field %a key \"path\" : (") + std::string(records) + ") -> " + std::string(NULLABLE_NODE_HANDLES);
    EXPECT_TRUE(verifies(argument("a", records), field));

    const std::string_view maps = "!nl.chunk<!storage.record<path: !storage.nullable<!storage.list<!storage.node_id>>>>";
    const std::string toMap = std::string("  %m = nl.record_to_map %a : (") + std::string(records) + ") -> " + std::string(maps);
    EXPECT_TRUE(verifies(argument("a", records), toMap));
}

TEST_F(ListHandleOpsTest, isReadByNoOpThatReadsAValue) {
    EXPECT_FALSE(verifies(argument("a", NODE_HANDLES), std::string("  nl.output(%a) : ") + std::string(NODE_HANDLES)));

    const std::string equality = std::string("  %e = nl.eq %a, %b : (") + std::string(NODE_HANDLES) + ", " + std::string(NODE_HANDLES)
                               + ") -> !nl.chunk<!storage.nullable<i1>>";
    EXPECT_FALSE(verifies(arguments(NODE_HANDLES, NODE_HANDLES), equality));

    const std::string order = std::string("  %e = nl.lt %a, %b : (") + std::string(NODE_HANDLES) + ", " + std::string(NODE_HANDLES)
                            + ") -> !nl.chunk<!storage.nullable<i1>>";
    EXPECT_FALSE(verifies(arguments(NODE_HANDLES, NODE_HANDLES), order));

    const std::string distinct = std::string("  %s = nl.distinct\n  %d = nl.distinct_filter %s, (%a) : ") + std::string(NODE_HANDLES);
    EXPECT_FALSE(verifies(argument("a", NODE_HANDLES), distinct));

    const std::string_view listsOfHandles = "!nl.chunk<!storage.list<!storage.list_ref<!storage.list<i64>>>>";
    EXPECT_FALSE(verifies(argument("a", listsOfHandles), std::string("  nl.output(%a) : ") + std::string(listsOfHandles)));
}
