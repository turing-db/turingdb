#include <gtest/gtest.h>

#include <string>
#include <string_view>

#include "mlir/Dialect/Func/IR/FuncOps.h"
#include "mlir/IR/BuiltinOps.h"
#include "mlir/IR/Diagnostics.h"
#include "mlir/IR/MLIRContext.h"
#include "mlir/Parser/Parser.h"

#include "DBDialect.h"
#include "IRContext.h"
#include "StorageDialect.h"

namespace {

// A db.list_comprehension builds one list per row, so its result is a column of lists. The
// element type may be left to lowering, as none.
class ListComprehensionResultTypeTest : public ::testing::Test {
protected:
    ListComprehensionResultTypeTest() {
        _context.getOrLoadDialect<mlir::func::FuncDialect>();
        _context.getOrLoadDialect<mlir::storage::Storage>();
        _context.getOrLoadDialect<mlir::db::DB>();
    }

    bool verifies(std::string_view resultType) {
        const mlir::ScopedDiagnosticHandler handler(&_context, [](mlir::Diagnostic&) {
            return mlir::success();
        });

        const std::string text = R"mlir(
module {
  func.func @main() {
    %xs = db.constant([1, 2])
    %ys = db.list_comprehension(%xs, {}) {
    ^bb0(%x: !db.column<none>, %tag: !db.column<ui64>):
      db.comprehension_yield tag %tag, %x : !db.column<none>
    } : (!db.column<!storage.list<i64>>) -> )mlir" + std::string(resultType) + R"mlir(
    db.output(%ys) : )mlir" + std::string(resultType) + R"mlir(
    return
  }
}
)mlir";

        return static_cast<bool>(mlir::parseSourceString<mlir::ModuleOp>(text, mlir::ParserConfig(&_context)));
    }

    db::IRContext _context;
};

}

TEST_F(ListComprehensionResultTypeTest, acceptsAColumnOfLists) {
    EXPECT_TRUE(verifies("!db.column<!storage.nullable<!storage.list<none>>>"));
    EXPECT_TRUE(verifies("!db.column<!storage.list<none>>"));
    EXPECT_TRUE(verifies("!db.column<!storage.list<!storage.any>>"));
}

TEST_F(ListComprehensionResultTypeTest, rejectsAColumnOfAnythingElse) {
    EXPECT_FALSE(verifies("!db.column<none>"));
    EXPECT_FALSE(verifies("!db.column<i64>"));
    EXPECT_FALSE(verifies("!db.column<!storage.nullable<i64>>"));
}
