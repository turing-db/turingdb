#pragma once

#include <stddef.h>
#include <stdint.h>

#include <span>
#include <vector>

#include "CellView.h"

namespace db {

class Column;
class NLDependentBuffer;

// What a row of a step holds in a column its join's condition reads
struct NLConditionRowValue {
    enum class Kind : uint8_t {
        Null,
        Integer,
        Boolean,
        Cell,
    };

    Kind _kind {Kind::Null};
    bool _boolean {false};
    int64_t _integer {0};
    CellView _cell;
};

using NLConditionRowReader = void (*)(const Column* column, size_t row, NLConditionRowValue& value);

// The condition of a dependent join, as a program the probe runs over the rows a key holds in
// the table before it writes a pair. A step writes one byte per row of the table, whether its
// answer is true. A null answer is neither true nor false, so a step whose answer a negation
// reads writes its false rows too.
class NLDependentCondition {
public:
    enum class Comparison : uint8_t {
        Equal,
        NotEqual,
        Greater,
        Less,
        GreaterOrEqual,
        LessOrEqual,
    };

    enum class StepKind : uint8_t {
        Compare,
        Truth,
        And,
        Or,
        Not,
        Select,
        Unknown,
    };

    // A condition column of the table, or a value of the row
    struct Operand {
        bool _ofTheTable {false};
        size_t _index {0};
    };

    // Compare reads _lhs and _rhs, and Truth _lhs alone. And, Or and Not read the steps _first
    // and _second. Select answers the step _second where the step _first is true and the step
    // _third elsewhere. Unknown answers null.
    struct Step {
        StepKind _kind {StepKind::Unknown};
        Comparison _comparison {Comparison::Equal};
        Operand _lhs;
        Operand _rhs;
        size_t _first {0};
        size_t _second {0};
        size_t _third {0};
        bool _writesFalse {false};
    };

    explicit NLDependentCondition(const NLDependentBuffer* buffer);
    ~NLDependentCondition();

    static NLConditionRowReader selectIntegerReader(bool nullable);
    static NLConditionRowReader selectBooleanReader(bool nullable);
    static NLConditionRowReader selectCellReader();

    // A column of the step read once per row: returns the index its operands name it by
    size_t addRowValue(const Column* column, NLConditionRowReader reader);

    // Returns the index later steps name the step by
    size_t addStep(const Step& step);

    // Ends the program on the step whose answer is the condition's
    void setResult(size_t step);

    // Tests the @param count rows from position @param begin of the table's run order against
    // row @param row of the step: one byte per row, whether the condition holds
    std::span<const uint8_t> test(size_t row, size_t begin, size_t count);

private:
    struct RowValue {
        const Column* _column {nullptr};
        NLConditionRowReader _reader {nullptr};
    };

    const NLDependentBuffer* _buffer {nullptr};
    std::vector<RowValue> _rowValues;
    std::vector<NLConditionRowValue> _rowScratch;
    std::vector<Step> _steps;
    std::vector<std::vector<uint8_t>> _true;
    std::vector<std::vector<uint8_t>> _false;
    size_t _result {0};

    void runCompare(const Step& step, size_t begin, size_t count, uint8_t* isTrue, uint8_t* isFalse) const;
    void runTruth(const Step& step, size_t begin, size_t count, uint8_t* isTrue, uint8_t* isFalse) const;
};

}
