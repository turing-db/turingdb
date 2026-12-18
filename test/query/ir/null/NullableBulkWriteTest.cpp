#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <array>
#include <optional>
#include <type_traits>
#include <vector>

#include "NLExecutor.h"
#include "NLProgram.h"

#include "ID.h"
#include "OptionalRef.h"
#include "columns/ColumnCombinations.h"
#include "columns/ColumnConst.h"
#include "columns/ColumnOperand.h"
#include "columns/ColumnOperators.h"
#include "columns/ColumnOptVector.h"
#include "columns/ColumnVector.h"
#include "columns/UnaryPredicates.h"
#include "metadata/PropertyType.h"

#include "ColumnOptVectorInvariants.h"
#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

using Int64Column = ColumnOptVector<int64_t>;
using BoolColumn = ColumnOptVector<CustomBool>;
using NodeIDColumn = ColumnVector<NodeID>;
using OptInt = std::optional<int64_t>;
using OptBool = std::optional<CustomBool>;

enum class NullShape {
    None,
    All,
    Alternating,
    LastRow,
    EverySeventh,
};

constexpr std::array<size_t, 9> ROW_COUNTS {0, 1, 63, 64, 65, 127, 128, 129, 1000};

constexpr std::array<NullShape, 5> SHAPES {
    NullShape::None,
    NullShape::All,
    NullShape::Alternating,
    NullShape::LastRow,
    NullShape::EverySeventh,
};

// Longer than any run, so every run shrinks a result this filled
constexpr size_t STALE_ROW_COUNT = 1100;

bool isNullRow(NullShape shape, size_t row, size_t rowCount) {
    switch (shape) {
        case NullShape::None:
            return false;
        break;
        case NullShape::All:
            return true;
        break;
        case NullShape::Alternating:
            return row % 2 == 1;
        break;
        case NullShape::LastRow:
            return row + 1 == rowCount;
        break;
        case NullShape::EverySeventh:
            return row % 7 == 3;
        break;
    }

    return false;
}

int64_t valueOf(size_t row) {
    return static_cast<int64_t>(row) * 3 - 1000;
}

OptInt rowOf(NullShape shape, size_t row, size_t rowCount, int64_t offset) {
    if (isNullRow(shape, row, rowCount)) {
        return std::nullopt;
    }

    return valueOf(row) + offset;
}

void fillRows(Int64Column& column, NullShape shape, size_t rowCount, int64_t offset) {
    column.clear();
    for (size_t row = 0; row < rowCount; row++) {
        const OptInt value = rowOf(shape, row, rowCount, offset);
        if (value.has_value()) {
            column.push_back(*value);
        } else {
            column.pushNull();
        }
    }
}

// What a previous step leaves in a result it reuses: nulls, a mask, and values that are not T {}
template <typename T>
void fillStale(ColumnOptVector<T>& column, T value) {
    column.clear();
    for (size_t row = 0; row < STALE_ROW_COUNT; row++) {
        if (row % 3 == 0) {
            column.pushNull();
        } else {
            column.push_back(value);
        }
    }
}

template <typename T>
void expectRows(const ColumnOptVector<T>& column, const std::vector<std::optional<T>>& expected) {
    expectColumnOptVectorInvariants(column);
    ASSERT_EQ(column.size(), expected.size());

    size_t nullCount = 0;
    for (size_t row = 0; row < expected.size(); row++) {
        const std::optional<T>& expectedRow = expected[row];
        nullCount += expectedRow.has_value() ? 0 : 1;

        EXPECT_EQ(column.get(row), expectedRow) << "row " << row;
        EXPECT_EQ(column.getValues()[row], expectedRow.value_or(T {})) << "row " << row;
    }

    EXPECT_EQ(column.getNullCount(), nullCount);

    const DynamicLargeBitMask<uint64_t>* validity = column.getValidity();
    if (nullCount == 0) {
        EXPECT_EQ(validity, nullptr);
        return;
    }

    ASSERT_NE(validity, nullptr);
    ASSERT_EQ(validity->size(), expected.size());

    for (size_t row = 0; row < expected.size(); row++) {
        EXPECT_EQ(validity->test(row), expected[row].has_value()) << "row " << row;
    }
}

OptInt presentValue(const int64_t& value) {
    return value;
}

OptInt presentValue(OptionalRef<int64_t> value) {
    return value;
}

// A null where an operand is one, and a null of its own where the sum is a multiple of 5
struct SumUnlessMultipleOfFive {
    template <typename T, typename U>
    OptInt operator()(const T& lhs, const U& rhs) const {
        const OptInt lhsValue = presentValue(lhs);
        const OptInt rhsValue = presentValue(rhs);

        if (!lhsValue.has_value() || !rhsValue.has_value()) {
            return std::nullopt;
        }

        const int64_t sum = *lhsValue + *rhsValue;
        if (sum % 5 == 0) {
            return std::nullopt;
        }

        return sum;
    }
};

struct Difference {
    int64_t operator()(const int64_t& lhs, const int64_t& rhs) const {
        return lhs - rhs;
    }
};

struct OddOrNullOnMultipleOfFour {
    template <typename T>
    OptBool operator()(const T& value) const {
        if (value % 4 == 0) {
            return std::nullopt;
        }

        return CustomBool {value % 2 != 0};
    }
};

template <typename Op>
std::vector<OptInt> expectedSums(const std::vector<OptInt>& lhs, const std::vector<OptInt>& rhs) {
    std::vector<OptInt> expected(lhs.size());
    for (size_t row = 0; row < lhs.size(); row++) {
        expected[row] = std::nullopt;
        if (lhs[row].has_value() && rhs[row].has_value()) {
            expected[row] = Op {}(*lhs[row], *rhs[row]);
        }
    }

    return expected;
}

std::vector<OptInt> rowsOf(NullShape shape, size_t rowCount, int64_t offset) {
    std::vector<OptInt> rows(rowCount);
    for (size_t row = 0; row < rowCount; row++) {
        rows[row] = rowOf(shape, row, rowCount, offset);
    }

    return rows;
}

// The IDs of an entity column, an OPTIONAL MATCH's invalid ID where the shape holds a null
void fillEntities(NodeIDColumn& column, NullShape shape, size_t rowCount, size_t divisor) {
    ChunkVector<NodeID>& ids = column.getRaw();
    ids.assign(rowCount, NodeID {});

    for (size_t row = 0; row < rowCount; row++) {
        if (!isNullRow(shape, row, rowCount)) {
            ids[row] = NodeID {row / divisor};
        }
    }
}

std::vector<OptBool> expectedEntityEquality(const NodeIDColumn& lhs, const NodeIDColumn& rhs) {
    std::vector<OptBool> expected(lhs.size());
    for (size_t row = 0; row < lhs.size(); row++) {
        const NodeID lhsID = lhs[row];
        const NodeID rhsID = rhs[row];

        if (lhsID.isValid() && rhsID.isValid()) {
            expected[row] = CustomBool {lhsID == rhsID};
        } else {
            expected[row] = std::nullopt;
        }
    }

    return expected;
}

}

class NullableBulkWriteTest : public TuringTest {
};

TEST_F(NullableBulkWriteTest, assignRowsWritesValuesAndValidity) {
    Int64Column reused;
    fillStale(reused, int64_t {77});

    for (const size_t rowCount : ROW_COUNTS) {
        for (const NullShape shape : SHAPES) {
            const std::vector<OptInt> expected = rowsOf(shape, rowCount, 0);
            const auto rowValue = [&expected](size_t row) {
                return expected[row];
            };

            reused.assignRows(rowCount, rowValue);
            expectRows(reused, expected);

            Int64Column fresh;
            fresh.assignRows(rowCount, rowValue);
            expectRows(fresh, expected);

            Int64Column stale;
            fillStale(stale, int64_t {77});
            stale.assignRows(rowCount, rowValue);
            expectRows(stale, expected);
        }
    }
}

TEST_F(NullableBulkWriteTest, assignRowsOfPlainValuesLeavesNoMask) {
    for (const size_t rowCount : ROW_COUNTS) {
        Int64Column column;
        fillStale(column, int64_t {77});

        column.assignRows(rowCount, [](size_t row) {
            return valueOf(row);
        });

        EXPECT_FALSE(column.hasMask());
        expectRows(column, rowsOf(NullShape::None, rowCount, 0));
    }
}

TEST_F(NullableBulkWriteTest, assignRowsOfAPlainColumn) {
    ColumnVector<int64_t> column(STALE_ROW_COUNT, int64_t {77});

    for (const size_t rowCount : ROW_COUNTS) {
        column.assignRows(rowCount, [](size_t row) {
            return valueOf(row);
        });

        ASSERT_EQ(column.size(), rowCount);
        for (size_t row = 0; row < rowCount; row++) {
            EXPECT_EQ(column[row], valueOf(row)) << "row " << row;
        }
    }
}

TEST_F(NullableBulkWriteTest, entityEqualityOverTwoIDColumns) {
    using Result = typename ColumnCombination<Eq, NodeIDColumn, NodeIDColumn>::ResultColumnType;
    static_assert(std::is_same_v<Result, BoolColumn>);

    BoolColumn reused;
    fillStale(reused, CustomBool {true});

    for (const size_t rowCount : ROW_COUNTS) {
        for (const NullShape lhsShape : SHAPES) {
            for (const NullShape rhsShape : {NullShape::None, NullShape::LastRow, NullShape::EverySeventh}) {
                NodeIDColumn lhs;
                NodeIDColumn rhs;
                fillEntities(lhs, lhsShape, rowCount, 2);
                fillEntities(rhs, rhsShape, rowCount, 3);

                const std::vector<OptBool> expected = expectedEntityEquality(lhs, rhs);

                BinaryPredicates::exec<Eq>(&reused, &lhs, &rhs);
                expectRows(reused, expected);

                BoolColumn stale;
                fillStale(stale, CustomBool {true});
                BinaryPredicates::exec<Eq>(&stale, &lhs, &rhs);
                expectRows(stale, expected);
            }
        }
    }
}

TEST_F(NullableBulkWriteTest, entityEqualityAgainstAConstant) {
    BoolColumn reused;
    fillStale(reused, CustomBool {true});

    for (const size_t rowCount : ROW_COUNTS) {
        for (const NullShape shape : SHAPES) {
            NodeIDColumn column;
            fillEntities(column, shape, rowCount, 1);

            for (const NodeID constantID : {NodeID {5}, NodeID {}}) {
                ColumnConst<NodeID> constant;
                constant.set(constantID);

                NodeIDColumn broadcast;
                broadcast.getRaw().assign(rowCount, constantID);

                const std::vector<OptBool> expected = expectedEntityEquality(column, broadcast);

                BinaryPredicates::exec<Eq>(&reused, &column, &constant);
                expectRows(reused, expected);

                BinaryPredicates::exec<Eq>(&reused, &constant, &column);
                expectRows(reused, expected);
            }
        }
    }
}

TEST_F(NullableBulkWriteTest, binaryOverTwoNullableOperands) {
    Int64Column reused;
    fillStale(reused, int64_t {77});

    for (const size_t rowCount : ROW_COUNTS) {
        for (const NullShape lhsShape : SHAPES) {
            for (const NullShape rhsShape : SHAPES) {
                Int64Column lhs;
                Int64Column rhs;
                fillRows(lhs, lhsShape, rowCount, 0);
                fillRows(rhs, rhsShape, rowCount, 7);

                const std::vector<OptInt> lhsRows = rowsOf(lhsShape, rowCount, 0);
                const std::vector<OptInt> rhsRows = rowsOf(rhsShape, rowCount, 7);
                const std::vector<OptInt> expected = expectedSums<SumUnlessMultipleOfFive>(lhsRows, rhsRows);

                BinaryOpExecutor<SumUnlessMultipleOfFive>::apply(&reused, &lhs, &rhs);
                expectRows(reused, expected);

                BinaryOpExecutor<SumUnlessMultipleOfFive>::apply(&lhs, &lhs, &rhs);
                expectRows(lhs, expected);
            }
        }
    }
}

TEST_F(NullableBulkWriteTest, binaryOverOneNullableOperand) {
    Int64Column reused;
    fillStale(reused, int64_t {77});

    for (const size_t rowCount : ROW_COUNTS) {
        for (const NullShape shape : SHAPES) {
            Int64Column nullable;
            fillRows(nullable, shape, rowCount, 0);

            ColumnVector<int64_t> plain;
            for (size_t row = 0; row < rowCount; row++) {
                plain.push_back(valueOf(row) + 7);
            }

            const std::vector<OptInt> nullableRows = rowsOf(shape, rowCount, 0);
            const std::vector<OptInt> plainRows = rowsOf(NullShape::None, rowCount, 7);

            BinaryOpExecutor<SumUnlessMultipleOfFive>::apply(&reused, &nullable, &plain);
            expectRows(reused, expectedSums<SumUnlessMultipleOfFive>(nullableRows, plainRows));

            BinaryOpExecutor<SumUnlessMultipleOfFive>::apply(&reused, &plain, &nullable);
            expectRows(reused, expectedSums<SumUnlessMultipleOfFive>(plainRows, nullableRows));
        }
    }
}

TEST_F(NullableBulkWriteTest, binaryOverAConstantOperand) {
    Int64Column reused;
    fillStale(reused, int64_t {77});

    for (const size_t rowCount : ROW_COUNTS) {
        for (const NullShape shape : SHAPES) {
            Int64Column nullable;
            fillRows(nullable, shape, rowCount, 0);
            const std::vector<OptInt> nullableRows = rowsOf(shape, rowCount, 0);

            for (const OptInt constantValue : {OptInt {11}, OptInt {}}) {
                ColumnConst<OptInt> constant;
                constant.setOptional(constantValue);
                const std::vector<OptInt> constantRows(rowCount, constantValue);

                BinaryOpExecutor<SumUnlessMultipleOfFive>::apply(&reused, &nullable, &constant);
                expectRows(reused, expectedSums<SumUnlessMultipleOfFive>(nullableRows, constantRows));

                BinaryOpExecutor<SumUnlessMultipleOfFive>::apply(&reused, &constant, &nullable);
                expectRows(reused, expectedSums<SumUnlessMultipleOfFive>(constantRows, nullableRows));
            }

            ColumnConst<int64_t> plainConstant;
            plainConstant.set(int64_t {13});
            const std::vector<OptInt> plainConstantRows(rowCount, OptInt {13});

            BinaryOpExecutor<SumUnlessMultipleOfFive>::apply(&reused, &nullable, &plainConstant);
            expectRows(reused, expectedSums<SumUnlessMultipleOfFive>(nullableRows, plainConstantRows));
        }
    }
}

TEST_F(NullableBulkWriteTest, binaryOfPlainValuesLeavesNoMask) {
    Int64Column reused;
    fillStale(reused, int64_t {77});

    for (const size_t rowCount : ROW_COUNTS) {
        ColumnVector<int64_t> lhs;
        ColumnVector<int64_t> rhs;
        for (size_t row = 0; row < rowCount; row++) {
            lhs.push_back(valueOf(row));
            rhs.push_back(valueOf(row) * 2);
        }

        std::vector<OptInt> expected(rowCount);
        for (size_t row = 0; row < rowCount; row++) {
            expected[row] = valueOf(row) - valueOf(row) * 2;
        }

        BinaryOpExecutor<Difference>::apply(&reused, &lhs, &rhs);
        EXPECT_FALSE(reused.hasMask());
        expectRows(reused, expected);

        fillStale(reused, int64_t {77});
    }
}

TEST_F(NullableBulkWriteTest, unaryOverAPlainColumn) {
    BoolColumn reused;
    fillStale(reused, CustomBool {true});

    for (const size_t rowCount : ROW_COUNTS) {
        ColumnVector<int64_t> operand;
        std::vector<OptBool> expected(rowCount);

        for (size_t row = 0; row < rowCount; row++) {
            const int64_t value = valueOf(row);
            operand.push_back(value);
            expected[row] = OddOrNullOnMultipleOfFour {}(value);
        }

        UnaryPredicateExecutor<OddOrNullOnMultipleOfFour>::apply(&reused, &operand);
        expectRows(reused, expected);
    }
}

TEST_F(NullableBulkWriteTest, survivorsOfANullableMask) {
    const NLMaskSurvivorFunction survivors = NLExecutor::selectMaskSurvivorFunction(NLTruthColumnKind::NullableBooleans);
    constexpr size_t SENTINEL = 123456;

    for (const size_t rowCount : ROW_COUNTS) {
        for (const NullShape shape : SHAPES) {
            for (const size_t truePeriod : {size_t {1}, size_t {3}, size_t {64}}) {
                BoolColumn mask;
                std::vector<size_t> expected {SENTINEL};

                for (size_t row = 0; row < rowCount; row++) {
                    const bool holds = row % truePeriod == 0;
                    if (isNullRow(shape, row, rowCount)) {
                        mask.pushNull();
                        continue;
                    }

                    mask.push_back(CustomBool {holds});
                    if (holds) {
                        expected.push_back(row);
                    }
                }

                ColumnVector<size_t> indices;
                indices.push_back(SENTINEL);
                survivors(&mask, &indices);

                EXPECT_EQ(std::vector<size_t>(indices.begin(), indices.end()), expected) << rowCount << " rows";
            }
        }
    }
}

TEST_F(NullableBulkWriteTest, survivorsOfABooleanMask) {
    const NLMaskSurvivorFunction survivors = NLExecutor::selectMaskSurvivorFunction(NLTruthColumnKind::Booleans);

    for (const size_t rowCount : ROW_COUNTS) {
        for (const size_t truePeriod : {size_t {1}, size_t {3}, size_t {64}, rowCount + 1}) {
            ColumnVector<CustomBool> mask;
            std::vector<size_t> expected;

            for (size_t row = 0; row < rowCount; row++) {
                const bool holds = row % truePeriod == 0;
                mask.push_back(CustomBool {holds});
                if (holds) {
                    expected.push_back(row);
                }
            }

            ColumnVector<size_t> indices;
            survivors(&mask, &indices);

            EXPECT_EQ(std::vector<size_t>(indices.begin(), indices.end()), expected) << rowCount << " rows";
        }
    }
}

TEST_F(NullableBulkWriteTest, gatherOfANullableColumn) {
    const NLGatherFunction gather = NLExecutor::selectOptGatherFunction(NLChunkKind::Int64);

    Int64Column reused;
    fillStale(reused, int64_t {77});

    for (const size_t rowCount : ROW_COUNTS) {
        for (const NullShape shape : SHAPES) {
            Int64Column input;
            fillRows(input, shape, rowCount, 0);
            const std::vector<OptInt> inputRows = rowsOf(shape, rowCount, 0);

            std::vector<size_t> indices;
            for (size_t row = 0; row < rowCount; row++) {
                indices.push_back(rowCount - 1 - row);
                indices.push_back((row * 7) % rowCount);
            }

            std::vector<OptInt> expected;
            for (const size_t index : indices) {
                expected.push_back(inputRows[index]);
            }

            gather(&input, indices, &reused);
            expectRows(reused, expected);
        }
    }
}
