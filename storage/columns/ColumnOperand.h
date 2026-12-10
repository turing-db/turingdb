#pragma once

#include <stddef.h>
#include <stdint.h>
#include <optional>
#include <type_traits>
#include <utility>

#include "ColumnVector.h"
#include "ColumnOptVector.h"
#include "ColumnConst.h"
#include "OptionalRef.h"

#include "BioAssert.h"

namespace db {

template <typename ColumnType>
inline constexpr bool IS_CONSTANT_COLUMN = false;

template <typename T>
inline constexpr bool IS_CONSTANT_COLUMN<ColumnConst<T>> = true;

template <typename T>
const T& constantOperand(const ColumnConst<T>* column) {
    return column->getRaw();
}

template <typename T>
OptionalRef<T> constantOperand(const ColumnConst<std::optional<T>>* column) {
    if (!column->isValid(0)) {
        return OptionalRef<T> {nullptr};
    }

    return OptionalRef<T> {&column->getValue(0)};
}

// An operand's rows, read through data pointers taken once rather than through the column
template <typename T>
struct PlainOperandRows {
    const T* _values {nullptr};

    [[gnu::always_inline]] const T& operator[](size_t row) const { return _values[row]; }
};

template <typename T>
struct NullableOperandRows {
    static constexpr size_t BITS_PER_WORD = ColumnOptVector<T>::ValidityMask::BITS_PER_ELEMENT;

    const T* _values {nullptr};
    const uint64_t* _validity {nullptr};

    [[gnu::always_inline]] OptionalRef<T> operator[](size_t row) const {
        const bool valid = _validity == nullptr || ((_validity[row / BITS_PER_WORD] >> (row % BITS_PER_WORD)) & 1) != 0;
        return OptionalRef<T> {valid ? _values + row : nullptr};
    }
};

template <typename T>
struct ConstantOperandRows {
    const T* _value {nullptr};

    [[gnu::always_inline]] const T& operator[](size_t) const { return *_value; }
};

template <typename T>
struct NullableConstantOperandRows {
    const T* _value {nullptr};

    [[gnu::always_inline]] OptionalRef<T> operator[](size_t) const { return OptionalRef<T> {_value}; }
};

template <typename T>
PlainOperandRows<T> operandRows(const ColumnVector<T>* column) {
    return PlainOperandRows<T> {column->getRaw().data()};
}

template <typename T>
NullableOperandRows<T> operandRows(const ColumnOptVector<T>* column) {
    const uint64_t* validity = column->getNullCount() == 0 ? nullptr : column->getValidity()->data();
    return NullableOperandRows<T> {column->getValues().data(), validity};
}

template <typename T>
ConstantOperandRows<T> operandRows(const ColumnConst<T>* column) {
    return ConstantOperandRows<T> {&constantOperand(column)};
}

template <typename T>
NullableConstantOperandRows<T> operandRows(const ColumnConst<std::optional<T>>* column) {
    const T* value = column->isValid(0) ? &column->getValue(0) : nullptr;
    return NullableConstantOperandRows<T> {value};
}

template <typename ColumnType>
auto operandRow(const ColumnType* column, size_t row) -> decltype(operandRows(column)[row]) {
    return operandRows(column)[row];
}

template <typename LhsColumn, typename RhsColumn>
size_t operandRowCount(const LhsColumn* lhs, const RhsColumn* rhs) {
    if constexpr (IS_CONSTANT_COLUMN<LhsColumn>) {
        return rhs->size();
    } else if constexpr (IS_CONSTANT_COLUMN<RhsColumn>) {
        return lhs->size();
    } else {
        bioassert(lhs->size() == rhs->size(), "Misshapen ColumnVectors.");
        return lhs->size();
    }
}

template <typename T>
void writeConstant(ColumnConst<T>* column, const T& value) {
    column->set(value);
}

template <typename T>
void writeConstant(ColumnConst<std::optional<T>>* column, const std::optional<T>& value) {
    column->setOptional(value);
}

/**
 * @brief Wrapper of overloads of @ref apply functions for different combinations of
 * operand shapes and outputs for executing operators and predicates.
 * @detail The role of this struct is to define once the logic for each possible
 * combination of operand and result columns. It is not concerned with the internal types
 * of its arguments.
 */
template <typename Op>
struct BinaryOpExecutor {
    template <typename ResColumn, typename LhsColumn, typename RhsColumn>
    static void apply(ResColumn* res,
                      const LhsColumn* lhs,
                      const RhsColumn* rhs,
                      Op op = {}) {
        const size_t size = operandRowCount(lhs, rhs);
        const auto lhsRows = operandRows(lhs);
        const auto rhsRows = operandRows(rhs);

        res->assignRows(size, [&op, lhsRows, rhsRows](size_t row) {
            return op(lhsRows[row], rhsRows[row]);
        });
    }

    template <typename Res, typename T, typename U>
    static void apply(ColumnConst<Res>* res,
                      const ColumnConst<T>* lhs,
                      const ColumnConst<U>* rhs,
                      Op op = {}) {
        const Res result(op(constantOperand(lhs), constantOperand(rhs)));
        writeConstant(res, result);
    }

    static_assert(std::is_trivially_copyable_v<Op>, "NOTE: Op passed by value in apply");
};

template <typename ColumnType>
struct ColumnOperandOf {
    using type = std::remove_cvref_t<decltype(operandRow(std::declval<const ColumnType*>(), size_t {0}))>;
};

template <typename ColumnType>
using ColumnOperand = typename ColumnOperandOf<ColumnType>::type;

}
