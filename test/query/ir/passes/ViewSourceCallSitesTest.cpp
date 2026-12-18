#include <gtest/gtest.h>

#include <stddef.h>

#include <string>
#include <vector>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/Parser/Parser.h"

#include "IRContext.h"
#include "IRViewOwners.h"
#include "IRViewSource.h"
#include "NLDialect.h"
#include "NLOps.h"
#include "StorageDialect.h"

#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace nl = mlir::nl;

namespace {

constexpr size_t SUBROUTINE_COUNT = 16;
constexpr size_t CALL_COUNT = 4;

}

// The owner of an argument of a subroutine is where the arguments of its calls point. The
// calls of every subroutine come from one walk of the function, however many arguments are
// asked about.
class ViewSourceCallSitesTest : public TuringTest {
protected:
    void initialize() override {
        _context.getOrLoadDialect<mlir::func::FuncDialect>();
        _context.getOrLoadDialect<mlir::storage::Storage>();
        _context.getOrLoadDialect<nl::NL>();
    }

    // SUBROUTINE_COUNT subroutines of @param argumentCount stored names each, each called
    // CALL_COUNT times in a loop
    static void program(size_t argumentCount, std::string& text) {
        const std::string chunk = "!nl.chunk<!storage.nullable<!storage.string>>";

        std::string types;
        std::string names;
        for (size_t argument = 0; argument < argumentCount; argument++) {
            types += (argument == 0 ? "" : ", ") + chunk;
            names += argument == 0 ? "%names" : ", %names";
        }

        text = "func.func @main() {\n"
               "  %nameType = nl.get_property_type(\"name\")\n"
               "  %state = nl.row_buffer\n"
               "  %people = nl.scan_nodes_by_label([\"Person\"])\n";

        for (size_t subroutine = 0; subroutine < SUBROUTINE_COUNT; subroutine++) {
            const std::string prefix = "%s" + std::to_string(subroutine) + "a";

            std::string arguments;
            std::string read;
            for (size_t argument = 0; argument < argumentCount; argument++) {
                const std::string name = prefix + std::to_string(argument);
                arguments += (argument == 0 ? "" : ", ") + name + ": " + chunk;
                read += (argument == 0 ? "" : ", ") + name;
            }

            text += "  %s" + std::to_string(subroutine) + " = nl.subroutine (" + arguments + ") {\n"
                  + "    nl.row_collect %state, (" + read + ") : " + types + "\n"
                  + "  }\n";
        }

        text += "  nl.for %p in %people : !nl.iter<!nl.chunk<!storage.node_id>> {\n"
                "    %names = nl.get_node_properties(%p, %nameType) : " + chunk + "\n";

        for (size_t subroutine = 0; subroutine < SUBROUTINE_COUNT; subroutine++) {
            for (size_t call = 0; call < CALL_COUNT; call++) {
                text += "    nl.call %s" + std::to_string(subroutine) + "(" + names + ") : " + types + "\n";
            }
        }

        text += "  }\n"
                "  func.return\n"
                "}\n";
    }

    // The walks of the function made while the owner of every subroutine argument of a program
    // of @param argumentCount arguments a subroutine is resolved, each owned by the function's
    // body as the stored names are
    void expectOneWalk(size_t argumentCount) {
        std::string text;
        program(argumentCount, text);

        const mlir::ParserConfig parserConfig(&_context);
        mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(text, parserConfig);
        ASSERT_TRUE(module) << text;

        mlir::func::FuncOp function = *module->getOps<mlir::func::FuncOp>().begin();
        mlir::Block* const functionBody = &function.getBody().front();

        std::vector<mlir::Value> arguments;
        function.walk([&arguments](nl::Subroutine subroutine) {
            for (const mlir::BlockArgument argument : subroutine.getBody()->getArguments()) {
                arguments.push_back(argument);
            }
        });
        ASSERT_EQ(arguments.size(), SUBROUTINE_COUNT * argumentCount);

        IRViewOwners owners(false);
        for (const mlir::Value argument : arguments) {
            EXPECT_EQ(owners.getOwner(argument), functionBody);
        }

        EXPECT_EQ(owners.getCallSites().getWalkCount(), 1u) << argumentCount << " arguments a subroutine";
    }

    IRContext _context;
};

TEST_F(ViewSourceCallSitesTest, walksTheFunctionOnceForFewArguments) {
    expectOneWalk(2);
}

TEST_F(ViewSourceCallSitesTest, walksTheFunctionOnceForManyArguments) {
    expectOneWalk(64);
}
