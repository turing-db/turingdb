#include <gtest/gtest.h>

#include <string>
#include <string_view>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/Diagnostics.h"
#include "mlir/Parser/Parser.h"
#include "llvm/Support/raw_ostream.h"

#include "IRContext.h"
#include "NLDialect.h"
#include "NLOps.h"
#include "StorageDialect.h"

namespace {

// The join of the friends of each node, written as the lowering lays it out: the table at the
// top, then for a chunk of nodes the enter, the body over the new keys, the collect, the probe
constexpr std::string_view FRIENDS_PROGRAM =
    "func.func @main() {\n"
    "  %friends = nl.dependent_buffer keys 1\n"
    "  %scan = nl.scan_nodes()\n"
    "  nl.for %p in %scan : !nl.iter<!nl.chunk<!storage.node_id>> {\n"
    "    %slot, %new, %keeps = nl.dependent_enter %friends, (%p) : !nl.chunk<!storage.node_id>\n"
    "    %edges = nl.get_out_edges(%new, {})\n"
    "    nl.for %s, %e, %t, %m in %edges : !nl.iter<!nl.chunk<!storage.node_id>, !nl.chunk<!storage.edge_id>, !nl.chunk<!storage.edge_type_id>, !nl.chunk<!storage.node_id>> {\n"
    "      nl.dependent_collect %friends, (%s), (%m) : {!nl.chunk<!storage.node_id>} {!nl.chunk<!storage.node_id>}\n"
    "    }\n"
    "    %joined = nl.dependent_probe %friends, %slot, (%p) : (!nl.chunk<!storage.node_id>) -> !nl.iter<!nl.chunk<!storage.node_id>, !nl.chunk<!storage.node_id>>\n"
    "    nl.for %k, %f in %joined : !nl.iter<!nl.chunk<!storage.node_id>, !nl.chunk<!storage.node_id>> {\n"
    "      nl.output(%k, %f) names [\"k\", \"f\"] : !nl.chunk<!storage.node_id>, !nl.chunk<!storage.node_id>\n"
    "    }\n"
    "  }\n"
    "  return\n"
    "}\n";

}

// The four nl ops of a dependent join: the table, the numbering of a chunk's keys, the filing
// of the body's rows and the pairing of each row with the rows of its slot.
class DependentJoinNLOpsTest : public ::testing::Test {
protected:
    DependentJoinNLOpsTest() {
        _context.getOrLoadDialect<mlir::func::FuncDialect>();
        _context.getOrLoadDialect<mlir::storage::Storage>();
        _context.getOrLoadDialect<mlir::nl::NL>();
    }

    bool verifies(const std::string& program) {
        const mlir::ScopedDiagnosticHandler handler(&_context, [this](mlir::Diagnostic& diagnostic) {
            _diagnostic = diagnostic.str();
            return mlir::success();
        });

        const mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(program,
                                                                                                mlir::ParserConfig(&_context));

        return static_cast<bool>(module);
    }

    void print(std::string_view text, std::string& printed) {
        const mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(text,
                                                                                                mlir::ParserConfig(&_context));
        ASSERT_TRUE(module) << text;

        mlir::ModuleOp moduleOp = module.get();
        llvm::raw_string_ostream stream(printed);
        moduleOp.print(stream);
    }

    void expectRejected(std::string_view from, std::string_view to, std::string_view message) {
        std::string program(FRIENDS_PROGRAM);
        const size_t at = program.find(from);
        ASSERT_NE(at, std::string::npos) << from;
        program.replace(at, from.size(), to);

        EXPECT_FALSE(verifies(program));
        EXPECT_NE(_diagnostic.find(message), std::string::npos) << _diagnostic;
    }

    db::IRContext _context;
    std::string _diagnostic;
};

TEST_F(DependentJoinNLOpsTest, printsWhatItParses) {
    std::string printed;
    print(FRIENDS_PROGRAM, printed);

    std::string printedAgain;
    print(printed, printedAgain);

    EXPECT_EQ(printed, printedAgain);
    EXPECT_NE(printed.find("nl.dependent_buffer keys 1"), std::string::npos) << printed;
    EXPECT_NE(printed.find("nl.dependent_enter %"), std::string::npos) << printed;
    EXPECT_NE(printed.find("nl.dependent_collect %"), std::string::npos) << printed;
    EXPECT_NE(printed.find("nl.dependent_probe %"), std::string::npos) << printed;
}

TEST_F(DependentJoinNLOpsTest, entersASlotPerRowThenTheNewKeysThenTheChoice) {
    EXPECT_TRUE(verifies(std::string(FRIENDS_PROGRAM))) << _diagnostic;

    const mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(FRIENDS_PROGRAM,
                                                                                            mlir::ParserConfig(&_context));
    ASSERT_TRUE(module);

    mlir::ModuleOp moduleOp = module.get();
    mlir::nl::DependentEnter enter;
    moduleOp.walk([&enter](mlir::nl::DependentEnter found) {
        enter = found;
    });
    ASSERT_TRUE(enter);

    ASSERT_EQ(enter->getNumResults(), 3);
    EXPECT_TRUE(mlir::cast<mlir::nl::ChunkType>(enter.getSlots().getType()).getElementType().isUnsignedInteger(64));
    EXPECT_EQ(enter.getNewKeys()[0].getType(), enter.getKeys()[0].getType());
    EXPECT_TRUE(enter.getKeeps().getType().isInteger(1));
}

TEST_F(DependentJoinNLOpsTest, collectsNoColumnForAFactorAddingNone) {
    std::string program(FRIENDS_PROGRAM);
    const std::string_view from = "(%s), (%m) : {!nl.chunk<!storage.node_id>} {!nl.chunk<!storage.node_id>}";
    program.replace(program.find(from), from.size(), "(%s), () : {!nl.chunk<!storage.node_id>}");

    EXPECT_TRUE(verifies(program)) << _diagnostic;
}

TEST_F(DependentJoinNLOpsTest, rejectsAnEnterOfAnotherKeyCount) {
    expectRejected("%slot, %new, %keeps = nl.dependent_enter %friends, (%p) : !nl.chunk<!storage.node_id>",
                   "%slot, %new, %new2, %keeps = nl.dependent_enter %friends, (%p, %p) : !nl.chunk<!storage.node_id>, !nl.chunk<!storage.node_id>",
                   "has 2 key columns, but its nl.dependent_buffer has 1");
}

TEST_F(DependentJoinNLOpsTest, rejectsACollectOfAnotherKeyCount) {
    expectRejected("nl.dependent_collect %friends, (%s), (%m) : {!nl.chunk<!storage.node_id>} {!nl.chunk<!storage.node_id>}",
                   "nl.dependent_collect %friends, (%s, %m), (%m) : {!nl.chunk<!storage.node_id>, !nl.chunk<!storage.node_id>} {!nl.chunk<!storage.node_id>}",
                   "has 2 key columns, but its nl.dependent_buffer has 1");
}

TEST_F(DependentJoinNLOpsTest, rejectsAProbeWhoseChunksDoNotLeadWithItsColumns) {
    std::string program(FRIENDS_PROGRAM);
    const std::string_view probe = "(%p) : (!nl.chunk<!storage.node_id>) -> !nl.iter<!nl.chunk<!storage.node_id>, !nl.chunk<!storage.node_id>>";
    const std::string_view loop = "in %joined : !nl.iter<!nl.chunk<!storage.node_id>, !nl.chunk<!storage.node_id>>";
    const std::string_view output = "names [\"k\", \"f\"] : !nl.chunk<!storage.node_id>,";
    program.replace(program.find(probe), probe.size(), "(%p) : (!nl.chunk<!storage.node_id>) -> !nl.iter<!nl.chunk<!storage.edge_id>, !nl.chunk<!storage.node_id>>");
    program.replace(program.find(loop), loop.size(), "in %joined : !nl.iter<!nl.chunk<!storage.edge_id>, !nl.chunk<!storage.node_id>>");
    program.replace(program.find(output), output.size(), "names [\"k\", \"f\"] : !nl.chunk<!storage.edge_id>,");

    EXPECT_FALSE(verifies(program));
    EXPECT_NE(_diagnostic.find("chunk 0 must have the type of column 0"), std::string::npos) << _diagnostic;
}
