#include <gtest/gtest.h>

#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

class OperandTypeErrorOperatorTest : public WriteQueryTest {
};

TEST_F(OperandTypeErrorOperatorTest, namesTheOperatorInTheAnalyzer) {
    expectError("RETURN datetime('2024-01-01T00:00:00Z') - 1",
                "Operands are not valid and compatible types for '-': 'DateTime' and 'Integer'");
    expectError("RETURN 'a' * 2", "Operands are not valid and compatible types for '*': 'String' and 'Integer'");
    expectError("RETURN 1 / duration(1)", "Operands are not valid and compatible types for '/': 'Integer' and 'Duration'");
    expectError("RETURN true % 2", "Operands are not valid and compatible types for '%': 'Bool' and 'Integer'");
    expectError("RETURN duration(1) ^ 2", "Operands are not valid and compatible types for '^': 'Duration' and 'Integer'");
}

TEST_F(OperandTypeErrorOperatorTest, namesTheOperatorOverCells) {
    expectError("UNWIND [datetime('2024-01-01T00:00:00Z'), 1] AS x RETURN x / 2",
                "Operands are not valid and compatible types for '/': 'DateTime' and 'Integer'");
    expectError("UNWIND [duration(1), 'x'] AS a UNWIND [2, 'y'] AS b RETURN a % b",
                "Operands are not valid and compatible types for '%': 'Duration' and 'Integer'");
    expectError("UNWIND [1, 'x'] AS a UNWIND [2, 'y'] AS b RETURN a ^ b",
                "Operands are not valid and compatible types for '^': 'Integer' and 'String'");
}
