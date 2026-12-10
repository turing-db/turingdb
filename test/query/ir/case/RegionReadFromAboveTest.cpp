#include <gtest/gtest.h>

#include <string>
#include <string_view>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/Diagnostics.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/Parser/Parser.h"

#include "DBDialect.h"
#include "DBOps.h"
#include "IRContext.h"
#include "StorageDialect.h"

namespace {

// MATCH (n) RETURN CASE WHEN n.age = 0 THEN <value> END, or coalesce(n.age, <value>), the
// region of <value> computing it from the age it carries in and what it reads from above
void writeProgram(std::string_view op, std::string_view value, std::string& program) {
    const std::string regionArguments = "  ^bb0(%ageIn: !db.column<!storage.nullable<i64>>):\n";
    const std::string firstRegion = op == "lazy_case"
                                      ? "    %c = db.eq %ageIn, %zero : (!db.column<!storage.nullable<i64>>, !db.column<i64>) -> !db.column<!storage.bool>\n"
                                        "    db.case_yield %c : !db.column<!storage.bool>\n"
                                      : "    db.case_yield %ageIn : !db.column<!storage.nullable<i64>>\n";

    program = "func.func @main() {\n"
              "  %n = db.scan_nodes() : !db.column<!storage.node_id>\n"
              "  %age = db.get_node_properties(%n, \"age\") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>\n"
              "  %zero = db.constant(0 : i64)\n"
              "  %hundred = db.constant(100 : i64)\n"
              "  %quotient = db.div %hundred, %zero : (!db.column<i64>, !db.column<i64>) -> !db.column<!storage.nullable<i64>>\n"
              "  %r = db."
              + std::string(op) + "({%age}) {\n"
              + regionArguments + firstRegion
              + "  }, {\n"
              + regionArguments + std::string(value)
              + "  } : (!db.column<!storage.nullable<i64>>) -> !db.column<!storage.nullable<i64>>\n"
                "  db.output(%r) : !db.column<!storage.nullable<i64>>\n"
                "  return\n"
                "}\n";
}

const char* const carriedAge = "    db.case_yield %ageIn : !db.column<!storage.nullable<i64>>\n";

const char* const constantFromAbove = "    db.case_yield %zero : !db.column<i64>\n";

const char* const quotientFromAbove = "    db.case_yield %quotient : !db.column<!storage.nullable<i64>>\n";

const char* const ageFromAbove = "    db.case_yield %age : !db.column<!storage.nullable<i64>>\n";

const char* const rankOfANodeFromAbove
    = "    %rank = db.get_node_properties(%n, \"rank\") : (!db.column<!storage.node_id>) -> !db.column<!storage.nullable<i64>>\n"
      "    db.case_yield %rank : !db.column<!storage.nullable<i64>>\n";

}

// A db.lazy_case or a db.coalesce runs each region over the rows that reach it, so a column of
// the rows a region reads comes in as an argument. A constant holds for every row and may be
// read from above, unless computing it may raise.
class RegionReadFromAboveTest : public ::testing::Test {
protected:
    RegionReadFromAboveTest() {
        _context.getOrLoadDialect<mlir::func::FuncDialect>();
        _context.getOrLoadDialect<mlir::storage::Storage>();
        _context.getOrLoadDialect<mlir::db::DB>();
    }

    bool verifies(std::string_view op, std::string_view value, std::string& diagnostics) {
        std::string program;
        writeProgram(op, value, program);

        const mlir::ScopedDiagnosticHandler handler(&_context, [&diagnostics](mlir::Diagnostic& diagnostic) {
            diagnostics += diagnostic.str();
            return mlir::success();
        });

        const mlir::OwningOpRef<mlir::ModuleOp> module = mlir::parseSourceString<mlir::ModuleOp>(program,
                                                                                                mlir::ParserConfig(&_context));

        return static_cast<bool>(module);
    }

    void expectRejected(std::string_view op, std::string_view value) {
        std::string diagnostics;
        EXPECT_FALSE(verifies(op, value, diagnostics)) << op << "\n" << value;
        EXPECT_NE(diagnostics.find("reads a column from above"), std::string::npos) << diagnostics;
    }

    void expectAccepted(std::string_view op, std::string_view value) {
        std::string diagnostics;
        EXPECT_TRUE(verifies(op, value, diagnostics)) << diagnostics;
    }

    db::IRContext _context;
};

TEST_F(RegionReadFromAboveTest, acceptsACarriedColumnAndAConstant) {
    for (const std::string_view op : {"lazy_case", "coalesce"}) {
        expectAccepted(op, carriedAge);
        expectAccepted(op, constantFromAbove);
    }
}

TEST_F(RegionReadFromAboveTest, rejectsAColumnOfTheRowsReadFromAbove) {
    for (const std::string_view op : {"lazy_case", "coalesce"}) {
        expectRejected(op, ageFromAbove);
        expectRejected(op, rankOfANodeFromAbove);
    }
}

TEST_F(RegionReadFromAboveTest, rejectsAConstantThatMayRaiseReadFromAbove) {
    for (const std::string_view op : {"lazy_case", "coalesce"}) {
        expectRejected(op, quotientFromAbove);
    }
}
