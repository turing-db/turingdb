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

// !storage.record_ref is the handle of a row of the table a query keeps the records of one
// type in. It names that record type and nothing else.
class RecordRefTypeTest : public ::testing::Test {
protected:
    RecordRefTypeTest() {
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

TEST_F(RecordRefTypeTest, roundTripsTheRecordItNames) {
    const std::string_view typeText = "!storage.record_ref<!storage.record<arrival: i64, path: !storage.list<!storage.node_id>>>";

    const mlir::Type type = parse(typeText);
    ASSERT_TRUE(type);

    std::string printed;
    llvm::raw_string_ostream stream(printed);
    type.print(stream);

    EXPECT_EQ(printed, typeText);
}

TEST_F(RecordRefTypeTest, handsBackTheRecordType) {
    const mlir::Type type = parse("!storage.record_ref<!storage.record<arrival: i64>>");
    ASSERT_TRUE(type);

    const mlir::storage::RecordType record = mlir::cast<mlir::storage::RecordRefType>(type).getRecordType();

    EXPECT_EQ(record.size(), 1u);
    EXPECT_TRUE(record.lookup("arrival").isSignlessInteger(64));
}

TEST_F(RecordRefTypeTest, twoHandlesOfOneRecordAreOneType) {
    const mlir::Type written = parse("!storage.record_ref<!storage.record<arrival: i64, nlc: !storage.string>>");
    const mlir::Type reordered = parse("!storage.record_ref<!storage.record<nlc: !storage.string, arrival: i64>>");

    ASSERT_TRUE(written);
    EXPECT_EQ(written, reordered);
}

TEST_F(RecordRefTypeTest, rejectsAHandleOfNoRecord) {
    EXPECT_FALSE(parse("!storage.record_ref<i64>"));
    EXPECT_FALSE(parse("!storage.record_ref<!storage.map>"));
    EXPECT_FALSE(parse("!storage.record_ref<!storage.list<!storage.record<arrival: i64>>>"));
}

TEST_F(RecordRefTypeTest, isAnElementOfAListAndOfANullable) {
    EXPECT_TRUE(parse("!storage.list<!storage.record_ref<!storage.record<arrival: i64>>>"));
    EXPECT_TRUE(parse("!storage.nullable<!storage.record_ref<!storage.record<arrival: i64>>>"));
}
