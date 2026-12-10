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

constexpr std::string_view RANGE_BODY =
    "    %range = db.range(%one, %n) : (!db.column<i64>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.list<i64>>\n"
    "    db.yield %range : !db.column<!storage.list<i64>>\n";

// MATCH (p) WITH p.age AS i, range(1, toInteger('3')) AS l RETURN i IN l, the lazy constant
// over @param rows with @param body, typed by @param signature
void writeProgram(std::string_view rows, std::string_view signature, std::string_view body, std::string& program) {
    program = "func.func @main() {\n"
              "  %p = db.scan_nodes() : !db.column<!storage.node_id>\n"
              "  %i = db.get_node_properties(%p, \"age\") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>\n"
              "  %one = db.constant(1 : i64)\n"
              "  %text = db.constant(\"3\" : !storage.string)\n"
              "  %n = db.to_integer(%text) : (!db.column<!storage.string>) -> !db.column<!storage.nullable<i64>>\n"
              "  %l = db.lazy_constant(" + std::string(rows) + ") : " + std::string(signature) + " {\n"
              + std::string(body)
              + "  }\n"
                "  %found = db.in %i, %l : (!db.column<!storage.nullable<i64>>, !db.column<!storage.list<i64>>) -> !db.column<!storage.bool>\n"
                "  db.output(%found) : !db.column<!storage.bool>\n"
                "  return\n"
                "}\n";
}

}

// A db.lazy_constant computes over constants alone for the rows that reach it, and yields
// the one value its result holds.
class LazyConstantOpTest : public ::testing::Test {
protected:
    static constexpr std::string_view SIGNATURE = "(!db.column<!storage.nullable<i64>>) -> !db.column<!storage.list<i64>>";

    LazyConstantOpTest() {
        _context.getOrLoadDialect<mlir::func::FuncDialect>();
        _context.getOrLoadDialect<mlir::storage::Storage>();
        _context.getOrLoadDialect<mlir::db::DB>();
    }

    bool verifies(std::string_view rows, std::string_view signature, std::string_view body) {
        std::string program;
        writeProgram(rows, signature, body, program);

        const mlir::ScopedDiagnosticHandler handler(&_context, [](mlir::Diagnostic&) {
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

    db::IRContext _context;
};

TEST_F(LazyConstantOpTest, printsWhatItParses) {
    std::string program;
    writeProgram("%i", SIGNATURE, RANGE_BODY, program);

    std::string printed;
    print(program, printed);

    std::string printedAgain;
    print(printed, printedAgain);

    EXPECT_EQ(printed, printedAgain);
    EXPECT_NE(printed.find("db.lazy_constant(%"), std::string::npos) << printed;
}

TEST_F(LazyConstantOpTest, acceptsABodyOverConstants) {
    EXPECT_TRUE(verifies("%i", SIGNATURE, RANGE_BODY));
}

TEST_F(LazyConstantOpTest, rejectsABodyReadingARow) {
    EXPECT_FALSE(verifies("%i",
                          SIGNATURE,
                          "    %range = db.range(%one, %i) : (!db.column<i64>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.list<i64>>\n"
                          "    db.yield %range : !db.column<!storage.list<i64>>\n"));
}

TEST_F(LazyConstantOpTest, rejectsAConstantForTheRowsReachingIt) {
    EXPECT_FALSE(verifies("%one", "(!db.column<i64>) -> !db.column<!storage.list<i64>>", RANGE_BODY));
}

TEST_F(LazyConstantOpTest, rejectsAYieldOfAnotherTypeThanTheResult) {
    EXPECT_FALSE(verifies("%i", SIGNATURE, "    db.yield %one : !db.column<i64>\n"));
}

TEST_F(LazyConstantOpTest, rejectsAYieldOfTwoColumns) {
    EXPECT_FALSE(verifies("%i",
                          SIGNATURE,
                          "    %range = db.range(%one, %n) : (!db.column<i64>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.list<i64>>\n"
                          "    db.yield %range, %range : !db.column<!storage.list<i64>>, !db.column<!storage.list<i64>>\n"));
}

TEST_F(LazyConstantOpTest, rejectsABodyTakingAnArgument) {
    EXPECT_FALSE(verifies("%i",
                          SIGNATURE,
                          "  ^bb0(%x: !db.column<i64>):\n"
                          "    %range = db.range(%x, %n) : (!db.column<i64>, !db.column<!storage.nullable<i64>>) -> !db.column<!storage.list<i64>>\n"
                          "    db.yield %range : !db.column<!storage.list<i64>>\n"));
}
