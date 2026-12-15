#include <gtest/gtest.h>

#include <string>
#include <string_view>
#include <utility>

#include "llvm/ADT/SmallVector.h"
#include "llvm/Support/raw_ostream.h"
#include "mlir/AsmParser/AsmParser.h"
#include "mlir/IR/BuiltinAttributes.h"
#include "mlir/IR/BuiltinTypes.h"
#include "mlir/IR/Diagnostics.h"
#include "mlir/IR/MLIRContext.h"

#include "IRContext.h"
#include "StorageDialect.h"
#include "StorageTypes.h"

namespace {

// !storage.record names the keys every row's map holds and the type of each one's values. Its
// fields are sorted by name, as the keys of a stored map are, so one set of fields is one type.
class RecordTypeTest : public ::testing::Test {
protected:
    RecordTypeTest() {
        _context.getOrLoadDialect<mlir::storage::Storage>();
    }

    mlir::Type parse(std::string_view typeText) {
        const mlir::ScopedDiagnosticHandler handler(&_context, [](mlir::Diagnostic&) {
            return mlir::success();
        });

        return mlir::parseType(typeText, &_context);
    }

    void print(mlir::Type type, std::string& text) {
        llvm::raw_string_ostream stream(text);
        type.print(stream);
    }

    void expectRoundTrip(std::string_view typeText) {
        const mlir::Type type = parse(typeText);
        ASSERT_TRUE(type) << typeText;

        std::string printed;
        print(type, printed);
        EXPECT_EQ(printed, typeText);
    }

    mlir::StringAttr name(std::string_view text) {
        return mlir::StringAttr::get(&_context, text);
    }

    db::IRContext _context;
};

}

TEST_F(RecordTypeTest, roundTripsARecordOfTwoFields) {
    expectRoundTrip("!storage.record<arrival: i64, path: !storage.list<!storage.node_id>>");
}

TEST_F(RecordTypeTest, roundTripsARecordOfNoField) {
    expectRoundTrip("!storage.record<>");
}

TEST_F(RecordTypeTest, roundTripsARecordInsideARecord) {
    expectRoundTrip("!storage.record<leg: !storage.record<depart: i64, ride: !storage.node_id>, rank: i64>");
}

TEST_F(RecordTypeTest, roundTripsANullableField) {
    expectRoundTrip("!storage.record<name: !storage.nullable<!storage.string>, value: !storage.any>");
}

TEST_F(RecordTypeTest, quotesANameThatIsNotABareIdentifier) {
    expectRoundTrip("!storage.record<\"\": i64, \"first name\": !storage.string, last: !storage.string>");
}

TEST_F(RecordTypeTest, sortsTheFieldsItParses) {
    const mlir::Type written = parse("!storage.record<path: !storage.list<!storage.node_id>, arrival: i64>");
    const mlir::Type sorted = parse("!storage.record<arrival: i64, path: !storage.list<!storage.node_id>>");

    ASSERT_TRUE(written);
    EXPECT_EQ(written, sorted);
}

TEST_F(RecordTypeTest, sortsTheFieldsItIsBuiltFrom) {
    llvm::SmallVector<std::pair<mlir::StringAttr, mlir::Type>> fields;
    fields.emplace_back(name("path"), mlir::storage::ListType::get(&_context, mlir::storage::NodeIDType::get(&_context)));
    fields.emplace_back(name("arrival"), mlir::IntegerType::get(&_context, 64));

    const mlir::storage::RecordType record = mlir::storage::RecordType::get(&_context, fields);

    EXPECT_EQ(mlir::Type(record), parse("!storage.record<arrival: i64, path: !storage.list<!storage.node_id>>"));
}

TEST_F(RecordTypeTest, rejectsANameWrittenTwice) {
    EXPECT_FALSE(parse("!storage.record<arrival: i64, arrival: i64>"));
    EXPECT_FALSE(parse("!storage.record<arrival: i64, path: i64, arrival: f64>"));
}

TEST_F(RecordTypeTest, rejectsAFieldWithNoType) {
    EXPECT_FALSE(parse("!storage.record<arrival>"));
    EXPECT_FALSE(parse("!storage.record<arrival: >"));
}

TEST_F(RecordTypeTest, looksAFieldUpByName) {
    const mlir::storage::RecordType record = llvm::cast<mlir::storage::RecordType>(parse("!storage.record<arrival: i64, path: !storage.list<!storage.node_id>, rank: f64>"));

    EXPECT_EQ(record.size(), 3u);
    EXPECT_EQ(record.lookup("arrival"), mlir::IntegerType::get(&_context, 64));
    EXPECT_EQ(record.lookup("rank"), mlir::Float64Type::get(&_context));
    EXPECT_TRUE(llvm::isa<mlir::storage::ListType>(record.lookup("path")));
}

TEST_F(RecordTypeTest, looksUpNoTypeForAKeyItLacks) {
    const mlir::storage::RecordType record = llvm::cast<mlir::storage::RecordType>(parse("!storage.record<arrival: i64, path: !storage.list<!storage.node_id>>"));

    EXPECT_FALSE(record.lookup("depart"));
    EXPECT_FALSE(record.lookup(""));
    EXPECT_FALSE(record.lookup("Arrival"));
}

TEST_F(RecordTypeTest, tellsTwoSetsOfFieldsApart) {
    EXPECT_NE(parse("!storage.record<arrival: i64>"), parse("!storage.record<arrival: f64>"));
    EXPECT_NE(parse("!storage.record<arrival: i64>"), parse("!storage.record<depart: i64>"));
    EXPECT_NE(parse("!storage.record<arrival: i64>"), parse("!storage.record<arrival: i64, depart: i64>"));
}
