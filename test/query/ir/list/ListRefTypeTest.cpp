#include <gtest/gtest.h>

#include <string>
#include <string_view>

#include "llvm/Support/raw_ostream.h"
#include "mlir/AsmParser/AsmParser.h"
#include "mlir/IR/BuiltinTypes.h"
#include "mlir/IR/Diagnostics.h"
#include "mlir/IR/MLIRContext.h"

#include "IRContext.h"
#include "StorageDialect.h"
#include "StorageTypes.h"

namespace {

// !storage.list_ref is the handle of a list: a flat list where it is, or a join of two
// handles. It names the list it lays out to and nothing else.
class ListRefTypeTest : public ::testing::Test {
protected:
    ListRefTypeTest() {
        _context.getOrLoadDialect<mlir::storage::Storage>();
    }

    mlir::Type parse(std::string_view typeText) {
        const mlir::ScopedDiagnosticHandler handler(&_context, [](mlir::Diagnostic&) {
            return mlir::success();
        });

        return mlir::parseType(typeText, &_context);
    }

    db::IRContext _context;
};

}

TEST_F(ListRefTypeTest, roundTripsTheListItNames) {
    const std::string_view typeText = "!storage.list_ref<!storage.list<!storage.node_id>>";

    const mlir::Type type = parse(typeText);
    ASSERT_TRUE(type);

    std::string printed;
    llvm::raw_string_ostream stream(printed);
    type.print(stream);

    EXPECT_EQ(printed, typeText);
}

TEST_F(ListRefTypeTest, handsBackTheListType) {
    const mlir::Type type = parse("!storage.list_ref<!storage.list<!storage.any>>");
    ASSERT_TRUE(type);

    const mlir::storage::ListType list = mlir::cast<mlir::storage::ListRefType>(type).getListType();

    EXPECT_TRUE(mlir::isa<mlir::storage::AnyType>(list.getElementType()));
}

TEST_F(ListRefTypeTest, rejectsAHandleOfNoList) {
    EXPECT_FALSE(parse("!storage.list_ref<i64>"));
    EXPECT_FALSE(parse("!storage.list_ref<!storage.node_id>"));
    EXPECT_FALSE(parse("!storage.list_ref<!storage.nullable<!storage.list<i64>>>"));
}

TEST_F(ListRefTypeTest, isAnElementOfAListAndOfANullable) {
    EXPECT_TRUE(parse("!storage.list<!storage.list_ref<!storage.list<i64>>>"));
    EXPECT_TRUE(parse("!storage.nullable<!storage.list_ref<!storage.list<i64>>>"));
    EXPECT_TRUE(parse("!storage.list_ref<!storage.list<!storage.list_ref<!storage.list<i64>>>>"));
}
