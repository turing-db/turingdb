#include <gtest/gtest.h>

#include <string>
#include <string_view>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/Diagnostics.h"
#include "mlir/Parser/Parser.h"
#include "llvm/Support/raw_ostream.h"

#include "DBDialect.h"
#include "DBOps.h"
#include "IRContext.h"
#include "StorageDialect.h"

namespace {

constexpr std::string_view JOIN_OPERAND_TYPES = " : (!db.dependent_factor, !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>";

constexpr std::string_view JOIN_RESULT_TYPES =
    ") -> (!db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>)\n";

constexpr std::string_view CONDITION_ARGUMENTS =
    "  ^bb0(%mIn: !db.column<!storage.node_id>, %friendAgeIn: !db.column<!storage.nullable<i64>>, %ageIn: !db.column<!storage.nullable<i64>>):\n";

constexpr std::string_view OLDER_FRIEND =
    "    %older = db.gt %friendAgeIn, %ageIn : (!db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>\n"
    "    db.yield %older : !db.column<!storage.bool>\n";

// MATCH (p)-->(m) WHERE m.age > p.age RETURN p, m, m.age, p.age: the hop and the read of m's
// age are the factor, and the comparison with p's age is the join's condition of
// @param arguments and @param body over @param conditionColumns
void writeProgram(std::string_view conditionColumns, std::string_view arguments, std::string_view body, std::string& program) {
    program = "func.func @main(%param: !db.column<i64> {storage.name = \"least\"}) {\n"
              "  %f = db.dependent_factor {\n"
              "  ^bb0(%n: !db.column<!storage.node_id>):\n"
              "    %s, %e, %t, %m = db.get_out_edges(%n, {}) : (!db.column<!storage.node_id>) -> (!db.column<!storage.node_id>, !db.column<!storage.edge_id>, !db.column<!storage.edge_type_id>, !db.column<!storage.node_id>)\n"
              "    %friendAge = db.get_node_properties(%m, \"age\") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>\n"
              "    db.yield %s, %m, %friendAge : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>\n"
              "  }\n"
              "  %p = db.scan_nodes() : !db.column<!storage.node_id>\n"
              "  %age = db.get_node_properties(%p, \"age\") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>\n"
              "  %k, %m, %friendAge, %a = db.dependent_join(%f, %p, {%age}) where({"
              + std::string(conditionColumns)
              + "}) {\n"
              + std::string(arguments)
              + std::string(body)
              + "  }"
              + std::string(JOIN_OPERAND_TYPES)
              + (conditionColumns.empty() ? "" : ", !db.column<!storage.nullable<i64>>")
              + std::string(JOIN_RESULT_TYPES)
              + "  db.output(%k, %m, %friendAge, %a) names [\"p\", \"m\", \"friendAge\", \"age\"] : !db.column<!storage.node_id>, !db.column<!storage.node_id>, !db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>\n"
                "  return\n"
                "}\n";
}

}

// A db.dependent_join may hold a condition: a body over the columns its factor adds and the
// condition columns of the row, which keeps the pairs it yields true for.
class DependentJoinConditionOpTest : public ::testing::Test {
protected:
    DependentJoinConditionOpTest() {
        _context.getOrLoadDialect<mlir::func::FuncDialect>();
        _context.getOrLoadDialect<mlir::storage::Storage>();
        _context.getOrLoadDialect<mlir::db::DB>();
    }

    bool verifies(std::string_view program) {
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

    void expectRejected(std::string_view conditionColumns, std::string_view arguments, std::string_view body, std::string_view message) {
        std::string program;
        writeProgram(conditionColumns, arguments, body, program);

        EXPECT_FALSE(verifies(program));
        EXPECT_NE(_diagnostic.find(message), std::string::npos) << _diagnostic;
    }

    db::IRContext _context;
    std::string _diagnostic;
};

TEST_F(DependentJoinConditionOpTest, printsWhatItParses) {
    std::string program;
    writeProgram("%age", CONDITION_ARGUMENTS, OLDER_FRIEND, program);

    std::string printed;
    print(program, printed);

    std::string printedAgain;
    print(printed, printedAgain);

    EXPECT_EQ(printed, printedAgain);
    EXPECT_NE(printed.find(") where({%"), std::string::npos) << printed;
}

TEST_F(DependentJoinConditionOpTest, acceptsAConditionOverTheFactorAndTheRow) {
    std::string program;
    writeProgram("%age", CONDITION_ARGUMENTS, OLDER_FRIEND, program);

    EXPECT_TRUE(verifies(program)) << _diagnostic;
}

TEST_F(DependentJoinConditionOpTest, acceptsAConditionReadingAParameterAndAConstant) {
    const std::string body =
        "    %zero = db.constant(0 : i64)\n"
        "    %positive = db.gt %friendAgeIn, %zero : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>\n"
        "    %enough = db.gte %ageIn, %param : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>\n"
        "    %both = db.and %positive, %enough : (!db.column<!storage.bool>, !db.column<!storage.bool>) -> !db.column<!storage.bool>\n"
        "    db.yield %both : !db.column<!storage.bool>\n";

    std::string program;
    writeProgram("%age", CONDITION_ARGUMENTS, body, program);

    EXPECT_TRUE(verifies(program)) << _diagnostic;
}

TEST_F(DependentJoinConditionOpTest, acceptsAConditionOverTheFactorAlone) {
    const std::string arguments = "  ^bb0(%mIn: !db.column<!storage.node_id>, %friendAgeIn: !db.column<!storage.nullable<i64>>):\n";
    const std::string body =
        "    %known = db.is_not_null %friendAgeIn : (!db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>\n"
        "    db.yield %known : !db.column<!storage.bool>\n";

    std::string program;
    writeProgram("", arguments, body, program);

    EXPECT_TRUE(verifies(program)) << _diagnostic;
}

TEST_F(DependentJoinConditionOpTest, rejectsAConditionTakingAnotherArgumentCount) {
    const std::string arguments = "  ^bb0(%friendAgeIn: !db.column<!storage.nullable<i64>>, %ageIn: !db.column<!storage.nullable<i64>>):\n";

    expectRejected("%age", arguments, OLDER_FRIEND, "takes the columns its factor adds, then its condition columns, 3 arguments, but takes 2");
}

TEST_F(DependentJoinConditionOpTest, rejectsAConditionArgumentOfAnotherType) {
    const std::string arguments =
        "  ^bb0(%mIn: !db.column<!storage.node_id>, %friendAgeIn: !db.column<!storage.nullable<i64>>, %ageIn: !db.column<i64>):\n";
    const std::string body =
        "    %older = db.gt %friendAgeIn, %ageIn : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>\n"
        "    db.yield %older : !db.column<!storage.bool>\n";

    expectRejected("%age", arguments, body, "argument 2 of its condition must be");
}

TEST_F(DependentJoinConditionOpTest, rejectsAConditionNotEndingInAYield) {
    const std::string body =
        "    %older = db.gt %friendAgeIn, %ageIn : (!db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>\n";

    expectRejected("%age", CONDITION_ARGUMENTS, body, "condition ends in a db.yield of the one column it tests");
}

TEST_F(DependentJoinConditionOpTest, rejectsAConditionYieldingTwoColumns) {
    const std::string body =
        "    %older = db.gt %friendAgeIn, %ageIn : (!db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>\n"
        "    db.yield %older, %older : !db.column<!storage.bool>, !db.column<!storage.bool>\n";

    expectRejected("%age", CONDITION_ARGUMENTS, body, "condition ends in a db.yield of the one column it tests");
}

TEST_F(DependentJoinConditionOpTest, rejectsAConditionReadingARowOutsideIt) {
    const std::string body =
        "    %older = db.gt %friendAgeIn, %age : (!db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>\n"
        "    db.yield %older : !db.column<!storage.bool>\n";

    expectRejected("%age", CONDITION_ARGUMENTS, body, "condition reads its arguments, constants and parameters alone");
}

TEST_F(DependentJoinConditionOpTest, rejectsAConditionThatMayRaise) {
    const std::string body =
        "    %ratio = db.div %friendAgeIn, %ageIn : (!db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.nullable<i64>>\n"
        "    %positive = db.gt %ratio, %param : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>\n"
        "    db.yield %positive : !db.column<!storage.bool>\n";

    expectRejected("%age", CONDITION_ARGUMENTS, body, "condition computes each row's answer from the row, raising on none, which db.div does not");
}

TEST_F(DependentJoinConditionOpTest, rejectsAConditionThatChangesItsRows) {
    const std::string body =
        "    %older = db.gt %friendAgeIn, %ageIn : (!db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>\n"
        "    %kept = db.filter(%older, {%older}) : (!db.column<!storage.bool>, !db.column<!storage.bool>) -> (!db.column<!storage.bool>)\n"
        "    db.yield %kept : !db.column<!storage.bool>\n";

    expectRejected("%age", CONDITION_ARGUMENTS, body, "condition computes each row's answer from the row, raising on none, which db.filter does not");
}

TEST_F(DependentJoinConditionOpTest, carriesItsConditionColumnsIntoItsCondition) {
    std::string program;
    writeProgram("%age", CONDITION_ARGUMENTS, OLDER_FRIEND, program);

    const mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(program,
                                                                                            mlir::ParserConfig(&_context));
    ASSERT_TRUE(module);

    mlir::ModuleOp moduleOp = module.get();
    mlir::db::DependentJoin join;
    moduleOp.walk([&join](mlir::db::DependentJoin found) {
        join = found;
    });
    ASSERT_TRUE(join);

    mlir::db::ColumnCarrierOpInterface carrier = mlir::cast<mlir::db::ColumnCarrierOpInterface>(join.getOperation());

    mlir::db::CarrySet carrySet;
    ASSERT_TRUE(carrier.getCarrySet(carrySet));
    EXPECT_EQ(carrySet._operandOffset, 2);
    EXPECT_EQ(carrySet._resultOffset, 3);
    EXPECT_EQ(carrySet._count, 1);

    mlir::db::RegionCarrySet regionCarrySet;
    ASSERT_TRUE(carrier.getRegionCarrySet(join.getCondition(), regionCarrySet));
    EXPECT_EQ(regionCarrySet._operandOffset, 3);
    EXPECT_EQ(regionCarrySet._argumentOffset, 2);
    EXPECT_EQ(regionCarrySet._count, 1);
    EXPECT_TRUE(regionCarrySet._repeatsRows);
    EXPECT_FALSE(regionCarrySet._handsBack);

    EXPECT_EQ(join.getConditionColumns().size(), 1);
    EXPECT_EQ(join.getConditionYield().getColumns().size(), 1);
}

TEST_F(DependentJoinConditionOpTest, findsWhatItReadsRunInvariantInOneWalk) {
    constexpr size_t DEPTH = 20000;

    std::string chain = "  %c = db.constant(true)\n"
                        "  %o0 = db.or %c, %c : (!db.column<i1>, !db.column<i1>) -> !db.column<!storage.bool>\n";
    std::string body = "    %older = db.gt %friendAgeIn, %ageIn : (!db.column<!storage.nullable<i64>>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.bool>\n"
                       "    %x0 = db.and %older, %o0 : (!db.column<!storage.bool>, !db.column<!storage.bool>) -> !db.column<!storage.bool>\n";
    for (size_t depth = 1; depth <= DEPTH; depth++) {
        const std::string index = std::to_string(depth);
        const std::string previous = std::to_string(depth - 1);
        chain += "  %o" + index + " = db.or %o" + previous + ", %c : (!db.column<!storage.bool>, !db.column<i1>) -> !db.column<!storage.bool>\n";
        body += "    %x" + index + " = db.and %x" + previous + ", %o" + index
              + " : (!db.column<!storage.bool>, !db.column<!storage.bool>) -> !db.column<!storage.bool>\n";
    }
    body += "    db.yield %x" + std::to_string(DEPTH) + " : !db.column<!storage.bool>\n";

    std::string program;
    writeProgram("%age", CONDITION_ARGUMENTS, body, program);
    program.insert(program.find('\n') + 1, chain);

    EXPECT_TRUE(verifies(program)) << _diagnostic;
}
