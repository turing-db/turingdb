#include <gtest/gtest.h>

#include <ctype.h>
#include <stddef.h>

#include <sstream>
#include <string>
#include <string_view>
#include <vector>

#include "CallV3Test.h"
#include "StringRowSink.h"

using namespace turing::test;

namespace {

using Rows = std::vector<StringRowSink::Row>;

}

// A WITH publishing constants alone lays them out over its rows, and the ops after it carry
// the layout. fold_constant_layouts has what reads a carried layout read the constant laid out
// over the rows again, and computes an op over such layouts once, over the constants.
class FoldConstantLayoutsTest : public CallV3Test {
protected:
    void dumpsAround(std::string_view query, std::string& before, std::string& after) {
        StringRowSink sink;
        runQuery("EXPLAIN (around fold_constant_layouts) " + std::string(query), sink);

        for (const StringRowSink::Row& row : sink.getRows()) {
            if (row.front() == "before fold_constant_layouts") {
                before = row.back();
            } else if (row.front() == "after fold_constant_layouts") {
                after = row.back();
            }
        }

        ASSERT_FALSE(before.empty()) << query;
        ASSERT_FALSE(after.empty()) << query;
    }

    void expectSameRows(std::string_view query, std::string_view literalQuery) {
        Rows rows;
        sortedRows(query, rows);

        Rows expected;
        sortedRows(literalQuery, expected);

        EXPECT_EQ(rows, expected) << query;
    }

    // The line of @param dump defining @param name
    static std::string definitionOf(const std::string& dump, const std::string& name) {
        std::istringstream lines(dump);
        std::string line;
        while (std::getline(lines, line)) {
            const size_t start = line.find_first_not_of(' ');
            if (start != std::string::npos && line.compare(start, name.size() + 3, name + " = ") == 0) {
                return line;
            }
        }

        return {};
    }

    // The operands of the first @param op of @param dump, as written
    static std::vector<std::string> operandsOf(const std::string& dump, const std::string& op) {
        const size_t opStart = dump.find(" = " + op);
        if (opStart == std::string::npos) {
            return {};
        }

        const size_t operandsStart = opStart + op.size() + 3;
        const std::string operands = dump.substr(operandsStart, dump.find(" : ", operandsStart) - operandsStart);

        const auto isNameCharacter = [](char character) {
            return std::isalnum(static_cast<unsigned char>(character)) || character == '_' || character == '#';
        };

        std::vector<std::string> names;
        for (size_t start = operands.find('%'); start != std::string::npos; start = operands.find('%', start + 1)) {
            size_t end = start + 1;
            while (end < operands.size() && isNameCharacter(operands[end])) {
                end++;
            }

            names.push_back(operands.substr(start, end - start));
        }

        return names;
    }

    // Whether @param name is a constant laid out over rows
    static bool laysOutAConstant(const std::string& dump, const std::string& name) {
        const std::string definition = definitionOf(dump, name);
        const std::vector<std::string> layoutOperands = operandsOf(definition, "db.broadcast_constant");
        if (layoutOperands.empty()) {
            return false;
        }

        return definitionOf(dump, layoutOperands.front()).find(" = db.constant(") != std::string::npos;
    }

private:
    void sortedRows(std::string_view query, Rows& rows) {
        StringRowSink sink;
        runQuery(query, sink);
        sink.sortedRows(rows);
    }
};

TEST_F(FoldConstantLayoutsTest, laysAListCarriedPastAnUnwindOverItsRows) {
    const std::string_view query = "UNWIND range(1, 5) AS i WITH [1, 2, 3] AS l UNWIND range(1, 4) AS j RETURN j, j IN l";

    std::string before;
    std::string after;
    dumpsAround(query, before, after);

    EXPECT_FALSE(laysOutAConstant(before, operandsOf(before, "db.in").back())) << before;
    EXPECT_TRUE(laysOutAConstant(after, operandsOf(after, "db.in").back())) << after;

    expectSameRows(query, "UNWIND range(1, 5) AS i UNWIND range(1, 4) AS j RETURN j, j IN [1, 2, 3]");
}

TEST_F(FoldConstantLayoutsTest, laysAListOverTheFilterCarryingItAlone) {
    const std::string_view query = "UNWIND range(1, 5) AS i WITH [1, 2, 3] AS l WHERE size(l) > 2 "
                                   "UNWIND range(1, 4) AS j RETURN j, j IN l";

    std::string before;
    std::string after;
    dumpsAround(query, before, after);

    EXPECT_FALSE(laysOutAConstant(before, operandsOf(before, "db.in").back())) << before;
    EXPECT_TRUE(laysOutAConstant(after, operandsOf(after, "db.in").back())) << after;

    expectSameRows(query, "UNWIND range(1, 5) AS i UNWIND range(1, 4) AS j RETURN j, j IN [1, 2, 3]");
}

TEST_F(FoldConstantLayoutsTest, laysAListCarriedIntoACaseOverItsRows) {
    const std::string_view query = "UNWIND range(1, 5) AS i WITH [1, 2, 3] AS l UNWIND range(1, 4) AS j "
                                   "RETURN j, CASE WHEN j > 1 THEN j IN l ELSE false END";

    std::string before;
    std::string after;
    dumpsAround(query, before, after);

    EXPECT_TRUE(laysOutAConstant(after, operandsOf(after, "db.in").back())) << after;

    expectSameRows(query, "UNWIND range(1, 5) AS i UNWIND range(1, 4) AS j RETURN j, CASE WHEN j > 1 THEN j IN [1, 2, 3] ELSE false END");
}

TEST_F(FoldConstantLayoutsTest, computesTheSizeOfALaidOutListOnce) {
    const std::string_view query = "UNWIND range(1, 5) AS i WITH [1, 2, 3] AS l UNWIND range(1, 4) AS j RETURN j, size(l)";

    std::string before;
    std::string after;
    dumpsAround(query, before, after);

    const std::string sizeOperand = operandsOf(after, "db.size").front();
    EXPECT_NE(definitionOf(after, sizeOperand).find(" = db.constant("), std::string::npos) << after;

    expectSameRows(query, "UNWIND range(1, 5) AS i UNWIND range(1, 4) AS j RETURN j, 3");
}

// The division raises on a zero divisor, so it stays over the rows, and no row reaches it
TEST_F(FoldConstantLayoutsTest, keepsADivisionThatMayRaiseOverItsRows) {
    const std::string_view query = "UNWIND range(1, 5) AS i WITH 0 AS z WHERE z > 1 UNWIND range(1, 4) AS j RETURN j, 10 / z";

    std::string before;
    std::string after;
    dumpsAround(query, before, after);

    const std::string divisor = operandsOf(after, "db.div").back();
    EXPECT_EQ(definitionOf(after, divisor).find(" = db.constant("), std::string::npos) << after;

    StringRowSink sink;
    runQuery(query, sink);
    EXPECT_TRUE(sink.getRows().empty());
}

// A created node's pending flag is one constant the dedup of a UNION branch carries as it is:
// it holds that value, not the branch's rows, so the node the branch returns is not laid out
// over it
TEST_F(FoldConstantLayoutsTest, laysNothingOverACarriedBareConstant) {
    StringRowSink sink;
    runWrite("UNWIND ['Remy', 'Nia', 'Kai', 'Zed'] AS name CREATE (k:Person {name: name + '2'}) WITH name, k "
             "CALL (name, k) { WITH name, k WHERE name = 'Remy' MERGE (n:Person {name: name}) RETURN n AS x "
             "UNION WITH name, k WHERE name IN ['Nia', 'Kai'] RETURN k AS x } RETURN x.name",
             sink);

    Rows rows;
    sink.sortedRows(rows);
    EXPECT_EQ(rows, (Rows {{"Kai2"}, {"Nia2"}, {"Remy"}}));
}
