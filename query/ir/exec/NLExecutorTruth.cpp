#include "NLExecutor.h"

#include <algorithm>
#include <bit>
#include <optional>

#include <spdlog/fmt/bundled/format.h>

#include "columns/ColumnOptVector.h"
#include "columns/ColumnVector.h"
#include "columns/ColumnConst.h"
#include "columns/NullableOperands.h"
#include "columns/UnaryPredicates.h"
#include "QueryTypeName.h"
#include "metadata/PropertyNull.h"
#include "metadata/PropertyType.h"
#include "columns/BinaryPredicates.h"

#include "NLProgram.h"
#include "NLRuntimeProperty.h"
#include "NLColumnKernels.h"

#include "LocalMemory.h"
#include "IRException.h"

using namespace db;

namespace {

using ValidityWord = NullableOperands::ValidityWord;

// Appends the rows that hold true and are valid, a word of rows at a time
void collectTrueRows(const CustomBool* values, const ValidityWord* validity, size_t rowCount, std::vector<size_t>& survivingRaw) {
    constexpr size_t BITS_PER_WORD = NullableOperands::BITS_PER_WORD;

    const auto collectWord = [&] [[gnu::always_inline]] (size_t word, size_t count) {
        const size_t start = word * BITS_PER_WORD;
        const ValidityWord valid = validity == nullptr ? ~ValidityWord {0} : validity[word];
        const NullableOperands::RowValues<CustomBool> rows {values};
        ValidityWord survivors = NullableOperands::trueRows(rows, start, count) & valid;

        while (survivors != 0) {
            survivingRaw.push_back(start + std::countr_zero(survivors));
            survivors &= survivors - 1;
        }
    };

    const size_t fullWordCount = rowCount / BITS_PER_WORD;
    for (size_t word = 0; word < fullWordCount; word++) {
        collectWord(word, BITS_PER_WORD);
    }

    const size_t tailRowCount = rowCount % BITS_PER_WORD;
    if (tailRowCount != 0) {
        collectWord(fullWordCount, tailRowCount);
    }
}

void collectBooleanSurvivors(const Column* mask, ColumnVector<size_t>* indices) {
    const std::vector<CustomBool>& maskRaw = static_cast<const ColumnVector<CustomBool>*>(mask)->getRaw();
    collectTrueRows(maskRaw.data(), nullptr, maskRaw.size(), indices->getRaw());
}

void collectOptBooleanSurvivors(const Column* mask, ColumnVector<size_t>* indices) {
    const ColumnOptVector<CustomBool>* typedMask = static_cast<const ColumnOptVector<CustomBool>*>(mask);
    const ValidityWord* validity = typedMask->getNullCount() == 0 ? nullptr : typedMask->getValidity()->data();

    collectTrueRows(typedMask->getValues().data(), validity, typedMask->size(), indices->getRaw());
}

// A null mask holds for no row, so a filter on one keeps nothing
void collectNoSurvivors(const Column*, ColumnVector<size_t>*) {
}

// The truth value a type-erased cell holds: its boolean, or null where it holds a null
std::optional<bool> cellTruth(CellView cell) {
    const CellTag tag = cell.getTag();

    switch (tag) {
        case CellTag::Bool:
            return static_cast<bool>(cell.getAs<types::Bool::Primitive>());
        break;

        case CellTag::Null:
            return std::nullopt;
        break;

        default:
            throw IRException(fmt::format("A condition must be a boolean, not '{}'", queryTypeName(tag)));
        break;
    }
}

void collectTaggedCellSurvivors(const Column* mask, ColumnVector<size_t>* indices) {
    const std::vector<CellView>& cells = static_cast<const ColumnVector<CellView>*>(mask)->getRaw();
    std::vector<size_t>& survivingRaw = indices->getRaw();

    for (size_t row = 0; row < cells.size(); row++) {
        if (cellTruth(cells[row]).value_or(false)) {
            survivingRaw.push_back(row);
        }
    }
}

void applyNotOnBooleans(Column* result, const Column* operand) {
    const std::vector<CustomBool>& operandRaw = static_cast<const ColumnVector<CustomBool>*>(operand)->getRaw();
    std::vector<CustomBool>& resultRaw = static_cast<ColumnVector<CustomBool>*>(result)->getRaw();

    resultRaw.resize(operandRaw.size());
    std::transform(operandRaw.begin(), operandRaw.end(), resultRaw.begin(), [](CustomBool value) {
        return CustomBool {!value};
    });
}

void applyNotOnOptBooleans(Column* result, const Column* operand) {
    UnaryPredicateExecutor<Not>::apply(static_cast<ColumnOptVector<CustomBool>*>(result),
                                       static_cast<const ColumnOptVector<CustomBool>*>(operand));
}

std::optional<CustomBool> negatedTruth(const auto& cell) {
    const std::optional<CustomBool> truth = truthValue(cell);
    if (!truth.has_value()) {
        return std::nullopt;
    }

    return CustomBool {!truth->_boolean};
}

void applyNotOnTaggedCells(Column* result, const Column* operand) {
    const std::vector<CellView>& operandRaw = static_cast<const ColumnVector<CellView>*>(operand)->getRaw();
    ColumnOptVector<CustomBool>* typedResult = static_cast<ColumnOptVector<CustomBool>*>(result);

    const CellView* cells = operandRaw.data();
    typedResult->assignRows(operandRaw.size(), [cells](size_t row) {
        return negatedTruth(cells[row]);
    });
}

void applyNotOnConstTaggedCell(Column* result, const Column* operand) {
    const CellView cell = static_cast<const ColumnConst<CellView>*>(operand)->getRaw();
    static_cast<ColumnConst<std::optional<CustomBool>>*>(result)->setOptional(negatedTruth(cell));
}

void applyNotOnConst(Column* result, const Column* operand) {
    const ColumnConst<CustomBool>* typedOperand = static_cast<const ColumnConst<CustomBool>*>(operand);
    ColumnConst<CustomBool>* typedResult = static_cast<ColumnConst<CustomBool>*>(result);
    UnaryPredicateExecutor<Not>::apply(typedResult, typedOperand);
}

void applyNotOnOptConst(Column* result, const Column* operand) {
    using OptBool = std::optional<CustomBool>;
    UnaryPredicateExecutor<Not>::apply(static_cast<ColumnConst<OptBool>*>(result),
                                       static_cast<const ColumnConst<OptBool>*>(operand));
}

// NOT of an unknown truth value is unknown; the ColumnConst<PropertyNull> result already
// reads as null, so nothing is computed.
void applyNotOnNullConst(Column*, const Column*) {
}

void applyIsNotTrueOnOptBooleans(Column* result, const Column* operand) {
    NullablePredicateExecutor::isNotTrue(static_cast<ColumnVector<CustomBool>*>(result),
                                         static_cast<const ColumnOptVector<CustomBool>*>(operand));
}

void applyIsNotTrueOnTaggedCells(Column* result, const Column* operand) {
    const std::vector<CellView>& operandRaw = static_cast<const ColumnVector<CellView>*>(operand)->getRaw();
    std::vector<CustomBool>& resultRaw = static_cast<ColumnVector<CustomBool>*>(result)->getRaw();

    resultRaw.resize(operandRaw.size());
    std::transform(operandRaw.begin(), operandRaw.end(), resultRaw.begin(), [](CellView cell) {
        return CustomBool {!cellTruth(cell).value_or(false)};
    });
}

void applyIsNotTrueOnNull(Column* result, const Column* operand) {
    static_cast<ColumnVector<CustomBool>*>(result)->getRaw().assign(operand->size(), CustomBool {true});
}

// The truth values of a condition column, read through data pointers taken once
struct BooleanTruths {
    const CustomBool* _values {nullptr};

    explicit BooleanTruths(const Column* column)
        : _values(static_cast<const ColumnVector<CustomBool>*>(column)->getRaw().data())
    {
    }

    std::optional<bool> operator[](size_t row) const {
        return static_cast<bool>(_values[row]);
    }
};

struct NullableBooleanTruths {
    const CustomBool* _values {nullptr};
    const ValidityWord* _validity {nullptr};

    explicit NullableBooleanTruths(const Column* column) {
        const ColumnOptVector<CustomBool>* booleans = static_cast<const ColumnOptVector<CustomBool>*>(column);

        _values = booleans->getValues().data();
        _validity = booleans->getNullCount() == 0 ? nullptr : booleans->getValidity()->data();
    }

    std::optional<bool> operator[](size_t row) const {
        constexpr size_t BITS_PER_WORD = NullableOperands::BITS_PER_WORD;

        const bool valid = _validity == nullptr || ((_validity[row / BITS_PER_WORD] >> (row % BITS_PER_WORD)) & 1) != 0;
        if (!valid) {
            return std::nullopt;
        }

        return static_cast<bool>(_values[row]);
    }
};

struct TaggedCellTruths {
    const CellView* _cells {nullptr};

    explicit TaggedCellTruths(const Column* column)
        : _cells(static_cast<const ColumnVector<CellView>*>(column)->getRaw().data())
    {
    }

    std::optional<bool> operator[](size_t row) const {
        return cellTruth(_cells[row]);
    }
};

// A null is not true, so a branch whose condition is the null literal never fires and its
// rows fall through to the next one
struct NullTruths {
    explicit NullTruths(const Column*)
    {
    }

    std::optional<bool> operator[](size_t) const {
        return std::nullopt;
    }
};

template <typename Truths>
std::optional<bool> readTruth(const Column* mask, size_t row) {
    return Truths(mask)[row];
}

template <typename Truths>
bool caseTest(const Column* condition, size_t row) {
    return Truths(condition)[row].value_or(false);
}

// The split of the rows reaching a condition in one pass, the test compiled into the loop
template <typename Truths>
size_t caseSplitRows(const Column* condition, std::span<const size_t> reaching, size_t* taken, size_t* rest) {
    const Truths truths(condition);

    size_t takenCount = 0;
    size_t restCount = 0;

    for (size_t index = 0; index < reaching.size(); index++) {
        const size_t row = reaching[index];
        const bool holds = truths[index].value_or(false);

        taken[takenCount] = row;
        rest[restCount] = row;
        takenCount += holds ? 1 : 0;
        restCount += holds ? 0 : 1;
    }

    return takenCount;
}

}

NLTruthReadFunction NLExecutor::selectTruthRead(NLTruthColumnKind kind) {
    switch (kind) {
        case NLTruthColumnKind::Booleans:
            return &readTruth<BooleanTruths>;
        break;

        case NLTruthColumnKind::NullableBooleans:
            return &readTruth<NullableBooleanTruths>;
        break;

        case NLTruthColumnKind::TaggedCells:
            return &readTruth<TaggedCellTruths>;
        break;

        case NLTruthColumnKind::UntypedNull:
            return &readTruth<NullTruths>;
        break;
    }

    throw IRException("Unhandled truth column kind");
}

NLCaseSplitFn NLExecutor::selectCaseSplit(NLTruthColumnKind kind) {
    switch (kind) {
        case NLTruthColumnKind::Booleans:
            return &caseSplitRows<BooleanTruths>;
        break;

        case NLTruthColumnKind::NullableBooleans:
            return &caseSplitRows<NullableBooleanTruths>;
        break;

        case NLTruthColumnKind::TaggedCells:
            return &caseSplitRows<TaggedCellTruths>;
        break;

        case NLTruthColumnKind::UntypedNull:
            return &caseSplitRows<NullTruths>;
        break;
    }

    throw IRException("Unhandled truth column kind");
}

NLCaseTestFn NLExecutor::selectCaseTest(NLTruthColumnKind kind) {
    switch (kind) {
        case NLTruthColumnKind::Booleans:
            return &caseTest<BooleanTruths>;
        break;

        case NLTruthColumnKind::NullableBooleans:
            return &caseTest<NullableBooleanTruths>;
        break;

        case NLTruthColumnKind::TaggedCells:
            return &caseTest<TaggedCellTruths>;
        break;

        case NLTruthColumnKind::UntypedNull:
            return &caseTest<NullTruths>;
        break;
    }

    throw IRException("Unhandled truth column kind");
}

NLUnaryFn NLExecutor::selectIsNotTrue(NLTruthColumnKind kind, LocalMemory* memory, Column*& result) {
    result = memory->alloc<ColumnVector<CustomBool>>();

    switch (kind) {
        case NLTruthColumnKind::Booleans:
            return &applyNotOnBooleans;
        break;

        case NLTruthColumnKind::NullableBooleans:
            return &applyIsNotTrueOnOptBooleans;
        break;

        case NLTruthColumnKind::TaggedCells:
            return &applyIsNotTrueOnTaggedCells;
        break;

        case NLTruthColumnKind::UntypedNull:
            return &applyIsNotTrueOnNull;
        break;
    }

    throw IRException("Unhandled truth column kind");
}

NLUnaryFn NLExecutor::selectNot(NLTruthColumnKind kind, LocalMemory* memory, Column*& result) {
    switch (kind) {
        case NLTruthColumnKind::Booleans:
            result = memory->alloc<ColumnVector<CustomBool>>();
            return &applyNotOnBooleans;
        break;

        case NLTruthColumnKind::NullableBooleans:
            result = memory->alloc<ColumnOptVector<CustomBool>>();
            return &applyNotOnOptBooleans;
        break;

        case NLTruthColumnKind::TaggedCells:
            result = memory->alloc<ColumnOptVector<CustomBool>>();
            return &applyNotOnTaggedCells;
        break;

        case NLTruthColumnKind::UntypedNull:
            throw IRException("nl.not reads the null literal only as a constant: rows of null are laid out as nullable booleans");
        break;
    }

    throw IRException("Unhandled truth column kind");
}

NLUnaryFn NLExecutor::selectConstantNot(NLTruthColumnKind kind, LocalMemory* memory, Column*& result) {
    switch (kind) {
        case NLTruthColumnKind::Booleans:
            result = memory->alloc<ColumnConst<CustomBool>>();
            return &applyNotOnConst;
        break;

        case NLTruthColumnKind::NullableBooleans:
            result = memory->alloc<ColumnConst<std::optional<CustomBool>>>();
            return &applyNotOnOptConst;
        break;

        case NLTruthColumnKind::TaggedCells:
            result = memory->alloc<ColumnConst<std::optional<CustomBool>>>();
            return &applyNotOnConstTaggedCell;
        break;

        case NLTruthColumnKind::UntypedNull:
            result = memory->alloc<ColumnConst<PropertyNull>>();
            return &applyNotOnNullConst;
        break;
    }

    throw IRException("Unhandled truth column kind");
}

NLMaskSurvivorFunction NLExecutor::selectMaskSurvivorFunction(NLTruthColumnKind kind) {
    switch (kind) {
        case NLTruthColumnKind::Booleans:
            return &collectBooleanSurvivors;
        break;

        case NLTruthColumnKind::NullableBooleans:
            return &collectOptBooleanSurvivors;
        break;

        case NLTruthColumnKind::TaggedCells:
            return &collectTaggedCellSurvivors;
        break;

        case NLTruthColumnKind::UntypedNull:
            return &collectNoSurvivors;
        break;
    }

    throw IRException("Unhandled truth column kind");
}
