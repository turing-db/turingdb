#include "NLDependentCondition.h"

#include <algorithm>
#include <functional>
#include <optional>

#include "NLDependentBuffer.h"
#include "columns/BinaryPredicates.h"
#include "columns/ColumnOptVector.h"
#include "columns/ColumnVector.h"
#include "metadata/PropertyType.h"

#include "BioAssert.h"

using namespace db;

namespace {

using Integer = types::Int64::Primitive;
using Flag = types::Bool::Primitive;
using ConditionColumn = NLDependentBuffer::ConditionColumn;

void readInteger(const Column* column, size_t row, NLConditionRowValue& value) {
    const ColumnVector<Integer>* integers = static_cast<const ColumnVector<Integer>*>(column);
    value._kind = NLConditionRowValue::Kind::Integer;
    value._integer = integers->getRaw()[row];
}

void readNullableInteger(const Column* column, size_t row, NLConditionRowValue& value) {
    const ColumnOptVector<Integer>* integers = static_cast<const ColumnOptVector<Integer>*>(column);
    if (!integers->isValid(row)) {
        value._kind = NLConditionRowValue::Kind::Null;
        return;
    }

    value._kind = NLConditionRowValue::Kind::Integer;
    value._integer = integers->getValues()[row];
}

void readBoolean(const Column* column, size_t row, NLConditionRowValue& value) {
    const ColumnVector<Flag>* flags = static_cast<const ColumnVector<Flag>*>(column);
    value._kind = NLConditionRowValue::Kind::Boolean;
    value._boolean = flags->getRaw()[row]._boolean;
}

void readNullableBoolean(const Column* column, size_t row, NLConditionRowValue& value) {
    const ColumnOptVector<Flag>* flags = static_cast<const ColumnOptVector<Flag>*>(column);
    if (!flags->isValid(row)) {
        value._kind = NLConditionRowValue::Kind::Null;
        return;
    }

    value._kind = NLConditionRowValue::Kind::Boolean;
    value._boolean = flags->getValues()[row]._boolean;
}

// A cell holding an integer is read as that integer. A cell of any other kind is compared as
// the cell it is, by the functor a comparison of two columns runs.
void readCell(const Column* column, size_t row, NLConditionRowValue& value) {
    const ColumnVector<CellView>* cells = static_cast<const ColumnVector<CellView>*>(column);
    const CellView cell = cells->getRaw()[row];
    const CellTag tag = cell.getTag();

    if (tag == CellTag::Null) {
        value._kind = NLConditionRowValue::Kind::Null;
    } else if (tag == CellTag::Int) {
        value._kind = NLConditionRowValue::Kind::Integer;
        value._integer = cell.getAs<Integer>();
    } else {
        value._kind = NLConditionRowValue::Kind::Cell;
        value._cell = cell;
    }
}

void writeAnswer(const std::optional<CustomBool>& answer, size_t row, uint8_t* isTrue, uint8_t* isFalse) {
    isTrue[row] = answer.has_value() && answer->_boolean;
    if (isFalse) {
        isFalse[row] = answer.has_value() && !answer->_boolean;
    }
}

void writeUnknown(size_t count, uint8_t* isTrue, uint8_t* isFalse) {
    std::fill_n(isTrue, count, uint8_t {0});
    if (isFalse) {
        std::fill_n(isFalse, count, uint8_t {0});
    }
}

template <typename Plain>
void compareColumns(const ConditionColumn& lhs, const ConditionColumn& rhs, size_t begin, size_t count, uint8_t* isTrue, uint8_t* isFalse) {
    const int64_t* const lhsValues = lhs._integers.data() + begin;
    const int64_t* const rhsValues = rhs._integers.data() + begin;
    const uint8_t* const lhsValid = lhs._valid.data() + begin;
    const uint8_t* const rhsValid = rhs._valid.data() + begin;

    for (size_t row = 0; row < count; row++) {
        const uint8_t valid = lhsValid[row] & rhsValid[row];
        const uint8_t holds = Plain {}(lhsValues[row], rhsValues[row]);
        isTrue[row] = valid & holds;
    }

    if (isFalse) {
        for (size_t row = 0; row < count; row++) {
            const uint8_t valid = lhsValid[row] & rhsValid[row];
            const uint8_t holds = Plain {}(lhsValues[row], rhsValues[row]);
            isFalse[row] = valid & (holds ^ 1);
        }
    }
}

// @param tableIsLeft: the comparison reads the column of the table first, then the row's value
template <typename Plain>
void compareWithInteger(int64_t value, const ConditionColumn& column, bool tableIsLeft, size_t begin, size_t count, uint8_t* isTrue, uint8_t* isFalse) {
    const int64_t* const values = column._integers.data() + begin;
    const uint8_t* const valid = column._valid.data() + begin;

    if (tableIsLeft) {
        for (size_t row = 0; row < count; row++) {
            const uint8_t holds = Plain {}(values[row], value);
            isTrue[row] = valid[row] & holds;
        }
    } else {
        for (size_t row = 0; row < count; row++) {
            const uint8_t holds = Plain {}(value, values[row]);
            isTrue[row] = valid[row] & holds;
        }
    }

    if (isFalse) {
        for (size_t row = 0; row < count; row++) {
            isFalse[row] = valid[row] & (isTrue[row] ^ 1);
        }
    }
}

template <typename Turing>
void compareWithCell(CellView cell, const ConditionColumn& column, bool tableIsLeft, size_t begin, size_t count, uint8_t* isTrue, uint8_t* isFalse) {
    const int64_t* const values = column._integers.data() + begin;
    const uint8_t* const valid = column._valid.data() + begin;

    for (size_t row = 0; row < count; row++) {
        const std::optional<Integer> held = valid[row] ? std::optional<Integer>(values[row]) : std::nullopt;
        const std::optional<CustomBool> answer = tableIsLeft ? Turing {}(held, cell) : Turing {}(cell, held);
        writeAnswer(answer, row, isTrue, isFalse);
    }
}

template <typename Plain, typename Turing>
void compare(const NLConditionRowValue* rowValues,
             const NLDependentBuffer* buffer,
             const NLDependentCondition::Step& step,
             size_t begin,
             size_t count,
             uint8_t* isTrue,
             uint8_t* isFalse) {
    const NLDependentCondition::Operand& lhs = step._lhs;
    const NLDependentCondition::Operand& rhs = step._rhs;

    if (lhs._ofTheTable && rhs._ofTheTable) {
        compareColumns<Plain>(buffer->getConditionColumn(lhs._index), buffer->getConditionColumn(rhs._index), begin, count, isTrue, isFalse);
        return;
    }

    const bool tableIsLeft = lhs._ofTheTable;
    const ConditionColumn& column = buffer->getConditionColumn(tableIsLeft ? lhs._index : rhs._index);
    const NLConditionRowValue& value = rowValues[tableIsLeft ? rhs._index : lhs._index];

    switch (value._kind) {
        case NLConditionRowValue::Kind::Integer:
            compareWithInteger<Plain>(value._integer, column, tableIsLeft, begin, count, isTrue, isFalse);
        break;
        case NLConditionRowValue::Kind::Cell:
            compareWithCell<Turing>(value._cell, column, tableIsLeft, begin, count, isTrue, isFalse);
        break;
        case NLConditionRowValue::Kind::Null:
        case NLConditionRowValue::Kind::Boolean:
            writeUnknown(count, isTrue, isFalse);
        break;
    }
}

}

NLDependentCondition::NLDependentCondition(const NLDependentBuffer* buffer)
    : _buffer(buffer)
{
}

NLDependentCondition::~NLDependentCondition() {
}

NLConditionRowReader NLDependentCondition::selectIntegerReader(bool nullable) {
    return nullable ? &readNullableInteger : &readInteger;
}

NLConditionRowReader NLDependentCondition::selectBooleanReader(bool nullable) {
    return nullable ? &readNullableBoolean : &readBoolean;
}

NLConditionRowReader NLDependentCondition::selectCellReader() {
    return &readCell;
}

size_t NLDependentCondition::addRowValue(const Column* column, NLConditionRowReader reader) {
    _rowValues.push_back(RowValue {column, reader});
    _rowScratch.emplace_back();

    return _rowValues.size() - 1;
}

size_t NLDependentCondition::addStep(const Step& step) {
    _steps.push_back(step);
    _true.emplace_back();
    _false.emplace_back();

    return _steps.size() - 1;
}

void NLDependentCondition::setResult(size_t step) {
    _result = step;

    for (Step& earlier : _steps) {
        earlier._writesFalse = false;
    }

    // A step later in the program reads only steps before it
    for (size_t index = _steps.size(); index-- > 0;) {
        const Step& reader = _steps[index];

        switch (reader._kind) {
            case StepKind::Not:
                _steps[reader._first]._writesFalse = true;
            break;
            case StepKind::And:
            case StepKind::Or:
                if (reader._writesFalse) {
                    _steps[reader._first]._writesFalse = true;
                    _steps[reader._second]._writesFalse = true;
                }
            break;
            case StepKind::Select:
                if (reader._writesFalse) {
                    _steps[reader._second]._writesFalse = true;
                    _steps[reader._third]._writesFalse = true;
                }
            break;
            case StepKind::Compare:
            case StepKind::Truth:
            case StepKind::Unknown:
            break;
        }
    }
}

std::span<const uint8_t> NLDependentCondition::test(size_t row, size_t begin, size_t count) {
    for (size_t index = 0; index < _rowValues.size(); index++) {
        const RowValue& rowValue = _rowValues[index];
        rowValue._reader(rowValue._column, row, _rowScratch[index]);
    }

    for (size_t index = 0; index < _steps.size(); index++) {
        const Step& step = _steps[index];

        std::vector<uint8_t>& trueRows = _true[index];
        if (trueRows.size() < count) {
            trueRows.resize(count);
        }

        std::vector<uint8_t>& falseRows = _false[index];
        if (step._writesFalse && falseRows.size() < count) {
            falseRows.resize(count);
        }

        uint8_t* const isTrue = trueRows.data();
        uint8_t* const isFalse = step._writesFalse ? falseRows.data() : nullptr;

        switch (step._kind) {
            case StepKind::Compare:
                runCompare(step, begin, count, isTrue, isFalse);
            break;
            case StepKind::Truth:
                runTruth(step, begin, count, isTrue, isFalse);
            break;
            case StepKind::And: {
                const uint8_t* const firstTrue = _true[step._first].data();
                const uint8_t* const secondTrue = _true[step._second].data();
                for (size_t tableRow = 0; tableRow < count; tableRow++) {
                    isTrue[tableRow] = firstTrue[tableRow] & secondTrue[tableRow];
                }

                if (isFalse) {
                    const uint8_t* const firstFalse = _false[step._first].data();
                    const uint8_t* const secondFalse = _false[step._second].data();
                    for (size_t tableRow = 0; tableRow < count; tableRow++) {
                        isFalse[tableRow] = firstFalse[tableRow] | secondFalse[tableRow];
                    }
                }
            }
            break;
            case StepKind::Or: {
                const uint8_t* const firstTrue = _true[step._first].data();
                const uint8_t* const secondTrue = _true[step._second].data();
                for (size_t tableRow = 0; tableRow < count; tableRow++) {
                    isTrue[tableRow] = firstTrue[tableRow] | secondTrue[tableRow];
                }

                if (isFalse) {
                    const uint8_t* const firstFalse = _false[step._first].data();
                    const uint8_t* const secondFalse = _false[step._second].data();
                    for (size_t tableRow = 0; tableRow < count; tableRow++) {
                        isFalse[tableRow] = firstFalse[tableRow] & secondFalse[tableRow];
                    }
                }
            }
            break;
            case StepKind::Not: {
                std::copy_n(_false[step._first].data(), count, isTrue);
                if (isFalse) {
                    std::copy_n(_true[step._first].data(), count, isFalse);
                }
            }
            break;
            case StepKind::Select: {
                const uint8_t* const chooses = _true[step._first].data();
                const uint8_t* const secondTrue = _true[step._second].data();
                const uint8_t* const thirdTrue = _true[step._third].data();
                for (size_t tableRow = 0; tableRow < count; tableRow++) {
                    isTrue[tableRow] = chooses[tableRow] ? secondTrue[tableRow] : thirdTrue[tableRow];
                }

                if (isFalse) {
                    const uint8_t* const secondFalse = _false[step._second].data();
                    const uint8_t* const thirdFalse = _false[step._third].data();
                    for (size_t tableRow = 0; tableRow < count; tableRow++) {
                        isFalse[tableRow] = chooses[tableRow] ? secondFalse[tableRow] : thirdFalse[tableRow];
                    }
                }
            }
            break;
            case StepKind::Unknown:
                writeUnknown(count, isTrue, isFalse);
            break;
        }
    }

    return std::span<const uint8_t>(_true[_result].data(), count);
}

void NLDependentCondition::runCompare(const Step& step, size_t begin, size_t count, uint8_t* isTrue, uint8_t* isFalse) const {
    const NLConditionRowValue* const rowValues = _rowScratch.data();

    switch (step._comparison) {
        case Comparison::Equal:
            compare<std::equal_to<>, Eq>(rowValues, _buffer, step, begin, count, isTrue, isFalse);
        break;
        case Comparison::NotEqual:
            compare<std::not_equal_to<>, Ne>(rowValues, _buffer, step, begin, count, isTrue, isFalse);
        break;
        case Comparison::Greater:
            compare<std::greater<>, Gt>(rowValues, _buffer, step, begin, count, isTrue, isFalse);
        break;
        case Comparison::Less:
            compare<std::less<>, Lt>(rowValues, _buffer, step, begin, count, isTrue, isFalse);
        break;
        case Comparison::GreaterOrEqual:
            compare<std::greater_equal<>, Gte>(rowValues, _buffer, step, begin, count, isTrue, isFalse);
        break;
        case Comparison::LessOrEqual:
            compare<std::less_equal<>, Lte>(rowValues, _buffer, step, begin, count, isTrue, isFalse);
        break;
    }
}

void NLDependentCondition::runTruth(const Step& step, size_t begin, size_t count, uint8_t* isTrue, uint8_t* isFalse) const {
    const Operand& operand = step._lhs;

    if (!operand._ofTheTable) {
        const NLConditionRowValue& value = _rowScratch[operand._index];
        const bool known = value._kind == NLConditionRowValue::Kind::Boolean;
        bioassert(known || value._kind == NLConditionRowValue::Kind::Null, "A condition reads a boolean of the row as its truth");

        std::fill_n(isTrue, count, static_cast<uint8_t>(known && value._boolean));
        if (isFalse) {
            std::fill_n(isFalse, count, static_cast<uint8_t>(known && !value._boolean));
        }

        return;
    }

    const ConditionColumn& column = _buffer->getConditionColumn(operand._index);
    const uint8_t* const flags = column._flags.data() + begin;
    const uint8_t* const valid = column._valid.data() + begin;

    for (size_t row = 0; row < count; row++) {
        isTrue[row] = valid[row] & flags[row];
    }

    if (isFalse) {
        for (size_t row = 0; row < count; row++) {
            isFalse[row] = valid[row] & (flags[row] ^ 1);
        }
    }
}
