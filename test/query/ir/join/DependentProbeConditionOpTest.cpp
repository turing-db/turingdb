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
#include "StorageDialect.h"

namespace {

constexpr std::string_view NODES = "!nl.chunk<!storage.node_id>";
constexpr std::string_view AGES = "!nl.chunk<!storage.nullable<i64>>";
constexpr std::string_view FLAGS = "!nl.chunk<!storage.nullable<i1>>";
constexpr std::string_view CELLS = "!nl.chunk<!storage.any>";

constexpr std::string_view ARGUMENTS = "    ^bb0(%m: NODES, %friendAge: AGES, %friendFrench: FLAGS, %age: AGES, %least: CELLS):\n";

constexpr std::string_view OLDER_FRIEND =
    "      %older = nl.gt %friendAge, %age : (AGES, AGES) -> FLAGS\n"
    "      nl.yield %older : FLAGS\n";

// The join of each node to its friends, the table holding a friend, its age and whether it
// is French, and the probe testing the condition of @param arguments and @param body over an
// age and a cell of the row
void writeProgram(std::string_view arguments, std::string_view body, std::string& program) {
    program = "func.func @main() {\n"
              "  %friends = nl.dependent_buffer keys 1\n"
              "  %scan = nl.scan_nodes()\n"
              "  %thirty = nl.constant(30 : i64)\n"
              "  nl.for %p in %scan : !nl.iter<NODES> {\n"
              "    %ageOfP = nl.to_nullable %thirty : (!nl.chunk<i64>) -> AGES\n"
              "    %cellOfP = nl.to_any %ageOfP : (AGES) -> CELLS\n"
              "    %slot, %new, %keeps = nl.dependent_enter %friends, (%p) : NODES\n"
              "    %joined = nl.dependent_probe %friends, %slot, (%p) where(%ageOfP, %cellOfP) {\n"
              + std::string(arguments)
              + std::string(body)
              + "    } : (NODES), (AGES, CELLS) -> !nl.iter<NODES, NODES, AGES, FLAGS>\n"
                "    nl.for %k, %f, %a, %french in %joined : !nl.iter<NODES, NODES, AGES, FLAGS> {\n"
                "      nl.output(%k, %f) names [\"k\", \"f\"] : NODES, NODES\n"
                "    }\n"
                "  }\n"
                "  return\n"
                "}\n";

    for (const auto& [name, type] : {std::pair {"NODES", NODES}, std::pair {"AGES", AGES}, std::pair {"FLAGS", FLAGS}, std::pair {"CELLS", CELLS}}) {
        const std::string_view from(name);
        for (size_t position = program.find(from); position != std::string::npos; position = program.find(from, position + type.size())) {
            program.replace(position, from.size(), type);
        }
    }
}

}

// The condition of an nl.dependent_probe: a program over the table's columns and the columns
// of the row it reads once per row, which the probe runs before it writes a pair.
class DependentProbeConditionOpTest : public ::testing::Test {
protected:
    DependentProbeConditionOpTest() {
        _context.getOrLoadDialect<mlir::func::FuncDialect>();
        _context.getOrLoadDialect<mlir::storage::Storage>();
        _context.getOrLoadDialect<mlir::nl::NL>();
    }

    bool verifies(std::string_view arguments, std::string_view body) {
        std::string program;
        writeProgram(arguments, body, program);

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

    void expectRejected(std::string_view arguments, std::string_view body, std::string_view message) {
        EXPECT_FALSE(verifies(arguments, body));
        EXPECT_NE(_diagnostic.find(message), std::string::npos) << _diagnostic;
    }

    db::IRContext _context;
    std::string _diagnostic;
};

TEST_F(DependentProbeConditionOpTest, printsWhatItParses) {
    std::string program;
    writeProgram(ARGUMENTS, OLDER_FRIEND, program);

    std::string printed;
    print(program, printed);

    std::string printedAgain;
    print(printed, printedAgain);

    EXPECT_EQ(printed, printedAgain);
    EXPECT_NE(printed.find(") where(%"), std::string::npos) << printed;
}

TEST_F(DependentProbeConditionOpTest, acceptsAComparisonOfTheTableWithTheRow) {
    EXPECT_TRUE(verifies(ARGUMENTS, OLDER_FRIEND)) << _diagnostic;
}

TEST_F(DependentProbeConditionOpTest, acceptsAComparisonWithACellOfTheRow) {
    const std::string_view body =
        "      %enough = nl.gte %least, %friendAge : (CELLS, AGES) -> FLAGS\n"
        "      nl.yield %enough : FLAGS\n";

    EXPECT_TRUE(verifies(ARGUMENTS, body)) << _diagnostic;
}

TEST_F(DependentProbeConditionOpTest, acceptsAnswersJoinedByAndOrNotAndCase) {
    const std::string_view body =
        "      %older = nl.gt %friendAge, %age : (AGES, AGES) -> FLAGS\n"
        "      %same = nl.eq %friendAge, %age : (AGES, AGES) -> FLAGS\n"
        "      %either = nl.or %older, %same : (FLAGS, FLAGS) -> FLAGS\n"
        "      %foreign = nl.not %friendFrench : (FLAGS) -> FLAGS\n"
        "      %both = nl.and %either, %foreign : (FLAGS, FLAGS) -> FLAGS\n"
        "      %chosen = nl.case({%friendFrench}, {%same}, %both) : (FLAGS, FLAGS, FLAGS) -> FLAGS\n"
        "      nl.yield %chosen : FLAGS\n";

    EXPECT_TRUE(verifies(ARGUMENTS, body)) << _diagnostic;
}

TEST_F(DependentProbeConditionOpTest, acceptsABooleanOfTheTableAsTheAnswer) {
    EXPECT_TRUE(verifies(ARGUMENTS, "      nl.yield %friendFrench : FLAGS\n")) << _diagnostic;
}

TEST_F(DependentProbeConditionOpTest, rejectsAConditionTakingAnotherArgumentCount) {
    const std::string_view arguments = "    ^bb0(%m: NODES, %friendAge: AGES, %friendFrench: FLAGS, %age: AGES):\n";

    expectRejected(arguments, OLDER_FRIEND, "takes the columns of its table, then its condition columns, 5 arguments, but takes 4");
}

TEST_F(DependentProbeConditionOpTest, rejectsAConditionArgumentOfAnotherType) {
    const std::string_view arguments = "    ^bb0(%m: NODES, %friendAge: AGES, %friendFrench: FLAGS, %age: CELLS, %least: CELLS):\n";
    const std::string_view body =
        "      %older = nl.gt %friendAge, %age : (AGES, CELLS) -> FLAGS\n"
        "      nl.yield %older : FLAGS\n";

    expectRejected(arguments, body, "argument 3 of its condition must be");
}

TEST_F(DependentProbeConditionOpTest, rejectsAConditionYieldingNoAnswer) {
    const std::string_view body =
        "      %older = nl.gt %friendAge, %age : (AGES, AGES) -> FLAGS\n"
        "      nl.yield\n";

    expectRejected(ARGUMENTS, body, "condition ends in an nl.yield of the one chunk it tests");
}

TEST_F(DependentProbeConditionOpTest, rejectsAConditionYieldingAColumnThatIsNoAnswer) {
    expectRejected(ARGUMENTS, "      nl.yield %friendAge : AGES\n", "condition ends in an nl.yield of the one chunk it tests");
}

TEST_F(DependentProbeConditionOpTest, rejectsAComparisonOfTheRowAlone) {
    const std::string_view body =
        "      %enough = nl.gte %age, %least : (AGES, CELLS) -> FLAGS\n"
        "      nl.yield %enough : FLAGS\n";

    expectRejected(ARGUMENTS, body, "condition compares an integer column of its table with another, or with an integer or a cell of the row");
}

TEST_F(DependentProbeConditionOpTest, rejectsAComparisonOfAColumnThatHoldsNoInteger) {
    const std::string_view body =
        "      %self = nl.eq %m, %age : (NODES, AGES) -> FLAGS\n"
        "      nl.yield %self : FLAGS\n";

    expectRejected(ARGUMENTS, body, "condition compares an integer column of its table with another, or with an integer or a cell of the row");
}

TEST_F(DependentProbeConditionOpTest, rejectsAComparisonOfAnAnswer) {
    const std::string_view body =
        "      %older = nl.gt %friendAge, %age : (AGES, AGES) -> FLAGS\n"
        "      %odd = nl.eq %older, %friendAge : (FLAGS, AGES) -> FLAGS\n"
        "      nl.yield %odd : FLAGS\n";

    expectRejected(ARGUMENTS, body, "condition compares an integer column of its table with another, or with an integer or a cell of the row");
}

TEST_F(DependentProbeConditionOpTest, rejectsAConnectiveOverAColumnThatHoldsNoBoolean) {
    const std::string_view body =
        "      %older = nl.gt %friendAge, %age : (AGES, AGES) -> FLAGS\n"
        "      %odd = nl.and %older, %age : (FLAGS, AGES) -> FLAGS\n"
        "      nl.yield %odd : FLAGS\n";

    expectRejected(ARGUMENTS, body, "condition joins the answers of its comparisons and the booleans among its arguments, which nl.and does not");
}

TEST_F(DependentProbeConditionOpTest, rejectsAnOpItsProgramCannotRun) {
    const std::string_view body =
        "      %sum = nl.add %friendAge, %age : (AGES, AGES) -> AGES\n"
        "      %older = nl.gt %sum, %age : (AGES, AGES) -> FLAGS\n"
        "      nl.yield %older : FLAGS\n";

    expectRejected(ARGUMENTS, body, "condition holds comparisons, nl.and, nl.or, nl.not and nl.case alone, not nl.add");
}

TEST_F(DependentProbeConditionOpTest, rejectsAConditionReadingAChunkOutsideIt) {
    const std::string_view body =
        "      %older = nl.gt %friendAge, %ageOfP : (AGES, AGES) -> FLAGS\n"
        "      nl.yield %older : FLAGS\n";

    expectRejected(ARGUMENTS, body, "condition compares an integer column of its table with another, or with an integer or a cell of the row");
}
