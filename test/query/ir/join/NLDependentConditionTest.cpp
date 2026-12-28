#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <optional>
#include <span>
#include <utility>
#include <vector>

#include "ID.h"
#include "NLDependentBuffer.h"
#include "NLDependentCondition.h"
#include "NLDependentProbeWriter.h"
#include "NLExecutor.h"
#include "NLProgram.h"
#include "columns/ColumnOptVector.h"
#include "columns/ColumnVector.h"
#include "metadata/PropertyType.h"

using namespace db;

namespace {

using Pairs = std::vector<std::pair<size_t, size_t>>;
using Step = NLDependentCondition::Step;
using StepKind = NLDependentCondition::StepKind;
using Comparison = NLDependentCondition::Comparison;

void fillNodes(std::initializer_list<uint64_t> ids, ColumnVector<NodeID>& column) {
    column.clear();
    for (const uint64_t id : ids) {
        column.push_back(NodeID(id));
    }
}

Step compare(Comparison comparison, bool lhsOfTheTable, size_t lhs, bool rhsOfTheTable, size_t rhs) {
    Step step;
    step._kind = StepKind::Compare;
    step._comparison = comparison;
    step._lhs = {lhsOfTheTable, lhs};
    step._rhs = {rhsOfTheTable, rhs};
    return step;
}

Step join(StepKind kind, size_t first, size_t second = 0, size_t third = 0) {
    Step step;
    step._kind = kind;
    step._first = first;
    step._second = second;
    step._third = third;
    return step;
}

}

// A table keyed on one node column. The key 7 holds the rows 0 to 4 and the key 5 the rows 5
// and 6, each with a minute, null at row 2, and a fixed flag, null at row 3:
//
//   row      0   1   2     3     4   5   6
//   minute  10  20  null  40    50  15  60
//   fixed    T   F   T    null   F   F   T
//
// The step holds three rows, on the keys 7, 5 and 7, whose after is 20, null and 45.
class NLDependentConditionTest : public ::testing::Test {
protected:
    NLDependentConditionTest()
        : _minutes({10, 20, std::nullopt, 40, 50, 15, 60}),
        _fixed({CustomBool(true), CustomBool(false), CustomBool(true), std::nullopt, CustomBool(false), CustomBool(false), CustomBool(true)}),
        _after({20, std::nullopt, 45}),
        _condition(&_buffer),
        _writer(&_buffer)
    {
        NLGroupHashKey key;
        key._keyAppend = NLExecutor::selectKeyAppendFunction(NLChunkKind::NodeID);
        key._packing = NLExecutor::selectKeyPacking(NLChunkKind::NodeID);
        key._shape = NLGroupKeyShape::Fixed;
        _buffer.addKey(key);
        _buffer.chooseTable();

        _buffer.addColumnBuffer(&_minutes, sizeof(int64_t));
        _buffer.addColumnBuffer(&_fixed, sizeof(types::Bool::Primitive));
        _minute = _buffer.addConditionColumn(0, NLDependentBuffer::selectIntegerFill(true));
        _flag = _buffer.addConditionColumn(1, NLDependentBuffer::selectBooleanFill(true));

        ColumnVector<NodeID> column;
        fillNodes({7, 5}, column);
        const Column* keys[] = {&column};
        _buffer.enter(std::span<const Column* const> {keys}, column.size());

        fillNodes({7, 7, 7, 7, 7, 5, 5}, column);
        _buffer.file(std::span<const Column* const> {keys}, column.size());
        _buffer.seal();

        _afterValue = _condition.addRowValue(&_after, NLDependentCondition::selectIntegerReader(true));
        _writer.setCondition(&_condition);
    }

    // Every pair the writer keeps, written @param chunkSize pairs at a time
    void collectPairs(size_t chunkSize, Pairs& pairs) {
        std::vector<size_t> probeRows(chunkSize);
        std::vector<size_t> tableRows(chunkSize);

        _writer.setSlots(_slots);
        while (_writer.isValid()) {
            const size_t pairCount = _writer.fill(probeRows, tableRows);
            if (pairCount == 0) {
                break;
            }

            EXPECT_LE(pairCount, chunkSize);
            for (size_t pair = 0; pair < pairCount; pair++) {
                pairs.emplace_back(probeRows[pair], tableRows[pair]);
            }
        }
    }

    void expectPairs(const Pairs& expected) {
        for (const size_t chunkSize : {size_t {1}, size_t {2}, size_t {3}, size_t {64}}) {
            Pairs pairs;
            collectPairs(chunkSize, pairs);
            EXPECT_EQ(pairs, expected) << "at " << chunkSize << " pairs a chunk";
        }
    }

    NLDependentBuffer _buffer;
    ColumnOptVector<types::Int64::Primitive> _minutes;
    ColumnOptVector<types::Bool::Primitive> _fixed;
    ColumnOptVector<types::Int64::Primitive> _after;
    NLDependentCondition _condition;
    NLDependentProbeWriter _writer;
    const std::vector<uint64_t> _slots {0, 1, 0};
    size_t _minute {0};
    size_t _flag {0};
    size_t _afterValue {0};
};

TEST_F(NLDependentConditionTest, keepsThePairsAComparisonHoldsFor) {
    _condition.setResult(_condition.addStep(compare(Comparison::GreaterOrEqual, true, _minute, false, _afterValue)));

    expectPairs({{0, 1}, {0, 3}, {0, 4}, {2, 4}});
}

TEST_F(NLDependentConditionTest, readsTheRowOnEitherSideOfAComparison) {
    _condition.setResult(_condition.addStep(compare(Comparison::Greater, false, _afterValue, true, _minute)));

    expectPairs({{0, 0}, {2, 0}, {2, 1}, {2, 3}});
}

// NOT (minute < after) holds where the comparison is false, and a null minute or a null after
// leaves it unknown
TEST_F(NLDependentConditionTest, keepsNoPairANegationLeavesUnknown) {
    const size_t early = _condition.addStep(compare(Comparison::Less, true, _minute, false, _afterValue));
    _condition.setResult(_condition.addStep(join(StepKind::Not, early)));

    expectPairs({{0, 1}, {0, 3}, {0, 4}, {2, 4}});
}

TEST_F(NLDependentConditionTest, joinsAnswersWithAndAndOr) {
    const size_t late = _condition.addStep(compare(Comparison::GreaterOrEqual, true, _minute, false, _afterValue));
    Step truth;
    truth._kind = StepKind::Truth;
    truth._lhs = {true, _flag};
    const size_t fixed = _condition.addStep(truth);

    const size_t both = _condition.addStep(join(StepKind::And, late, fixed));
    _condition.setResult(both);
    expectPairs({});

    _condition.setResult(_condition.addStep(join(StepKind::Or, late, fixed)));
    expectPairs({{0, 0}, {0, 1}, {0, 2}, {0, 3}, {0, 4}, {1, 6}, {2, 0}, {2, 2}, {2, 4}});
}

// CASE WHEN fixed THEN minute < after ELSE minute >= after END: a null flag takes the ELSE
TEST_F(NLDependentConditionTest, selectsTheBranchOfEachRow) {
    Step truth;
    truth._kind = StepKind::Truth;
    truth._lhs = {true, _flag};
    const size_t fixed = _condition.addStep(truth);
    const size_t early = _condition.addStep(compare(Comparison::Less, true, _minute, false, _afterValue));
    const size_t late = _condition.addStep(compare(Comparison::GreaterOrEqual, true, _minute, false, _afterValue));
    _condition.setResult(_condition.addStep(join(StepKind::Select, fixed, early, late)));

    expectPairs({{0, 0}, {0, 1}, {0, 3}, {0, 4}, {2, 0}, {2, 4}});
}

TEST_F(NLDependentConditionTest, comparesTwoColumnsOfTheTable) {
    const size_t again = _buffer.addConditionColumn(0, NLDependentBuffer::selectIntegerFill(true));
    EXPECT_EQ(again, _minute);

    _condition.setResult(_condition.addStep(compare(Comparison::Equal, true, _minute, true, _minute)));

    expectPairs({{0, 0}, {0, 1}, {0, 3}, {0, 4}, {1, 5}, {1, 6}, {2, 0}, {2, 1}, {2, 3}, {2, 4}});
}
