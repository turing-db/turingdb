#pragma once

#include <stddef.h>
#include <stdint.h>
#include <algorithm>
#include <bit>
#include <optional>
#include <type_traits>

#include "ColumnVector.h"
#include "ColumnOptVector.h"
#include "ColumnConst.h"
#include "ColumnOperand.h"
#include "TypeUtils.h"
#include "metadata/PropertyType.h"

#include "BitPacking.h"
#include "Bitmask.h"
#include "BioAssert.h"

namespace db {

template <typename ColumnType>
using ElementOf = TypeUtils::unwrap_optional_t<ColumnOperand<ColumnType>>;

template <typename ColumnType>
inline constexpr bool IS_NULLABLE_VECTOR = false;

template <typename T>
inline constexpr bool IS_NULLABLE_VECTOR<ColumnOptVector<T>> = true;

/**
 * @brief The values and validity of an operand of a nullable result, read alike whether
 * it is a vector, a nullable vector or a constant. A null slot reads as T {}.
 */
struct NullableOperands {
    using ValidityWord = uint64_t;
    using ValidityMask = DynamicLargeBitMask<ValidityWord>;

    static constexpr size_t BITS_PER_WORD = ValidityMask::BITS_PER_ELEMENT;

    template <typename T>
    struct RowValues {
        const T* _values {nullptr};

        const T& operator[](size_t row) const { return _values[row]; }
    };

    template <typename T>
    struct BroadcastValue {
        T _value {};

        const T& operator[](size_t) const { return _value; }
    };

    template <typename T>
    static RowValues<T> operandValues(const ColumnVector<T>* column) {
        return RowValues<T> {column->getRaw().data()};
    }

    template <typename T>
    static RowValues<T> operandValues(const ColumnOptVector<T>* column) {
        return RowValues<T> {column->getValues().data()};
    }

    template <typename T>
    static BroadcastValue<T> operandValues(const ColumnConst<T>* column) {
        return BroadcastValue<T> {column->getRaw()};
    }

    template <typename T>
    static BroadcastValue<T> operandValues(const ColumnConst<std::optional<T>>* column) {
        return BroadcastValue<T> {column->get(0).value_or(T {})};
    }

    template <typename ColumnType>
    static const ValidityMask* operandValidity(const ColumnType* column) {
        return nullptr;
    }

    template <typename T>
    static const ValidityMask* operandValidity(const ColumnOptVector<T>* column) {
        return column->getNullCount() == 0 ? nullptr : column->getValidity();
    }

    template <typename ColumnType>
    static bool holdsNullConstant(const ColumnType* column) {
        return false;
    }

    template <typename T>
    static bool holdsNullConstant(const ColumnConst<std::optional<T>>* column) {
        return !column->isValid(0);
    }

    // Writes rowValue(row, valid) into every row, valid telling whether the row holds a value
    template <typename T, typename RowValue>
    static void writeRowsByValidity(T* values, const ValidityMask* validity, size_t size, RowValue rowValue) {
        if (validity == nullptr) {
            for (size_t row = 0; row < size; row++) {
                values[row] = rowValue(row, true);
            }
            return;
        }

        const ValidityWord* words = validity->data();
        for (size_t start = 0; start < size; start += BITS_PER_WORD) {
            const ValidityWord valid = words[start / BITS_PER_WORD];
            const size_t count = std::min(BITS_PER_WORD, size - start);

            for (size_t bit = 0; bit < count; bit++) {
                values[start + bit] = rowValue(start + bit, ((valid >> bit) & 1) != 0);
            }
        }
    }

    // Writes rowValue(row) into every valid row and T {} into every null row
    template <typename T, typename RowValue>
    static void writeRows(T* values, const ValidityMask* validity, size_t size, RowValue rowValue) {
        writeRowsByValidity(values, validity, size, [&rowValue](size_t row, bool valid) {
            const T value = rowValue(row);
            return valid ? value : T {};
        });
    }

    // As writeRows, but calls rowValue on the valid rows only
    template <typename T, typename RowValue>
    static void writeValidRows(T* values, const ValidityMask* validity, size_t size, RowValue rowValue) {
        if (validity == nullptr) {
            for (size_t row = 0; row < size; row++) {
                values[row] = rowValue(row);
            }
            return;
        }

        const ValidityWord* words = validity->data();
        for (size_t start = 0; start < size; start += BITS_PER_WORD) {
            const size_t count = std::min(BITS_PER_WORD, size - start);
            writeValidWordRows(values, start, words[start / BITS_PER_WORD], count, rowValue);
        }
    }

    template <typename T, typename RowValue>
    static void writeValidWordRows(T* values, size_t start, ValidityWord valid, size_t count, RowValue rowValue) {
        const ValidityWord inRange = ValidityMask::lowBits(count);
        ValidityWord validRows = valid & inRange;

        if (validRows == inRange) {
            for (size_t bit = 0; bit < count; bit++) {
                values[start + bit] = rowValue(start + bit);
            }
            return;
        }

        std::fill_n(values + start, count, T {});

        while (validRows != 0) {
            const size_t row = start + std::countr_zero(validRows);
            values[row] = rowValue(row);
            validRows &= validRows - 1;
        }
    }

    static ValidityWord validWord(const ValidityMask* validity, size_t word) {
        return validity == nullptr ? ~ValidityWord {0} : validity->data()[word];
    }

    // The rows of [start, start + count) whose boolean is true, as the bits of a word
    template <typename Values>
    [[gnu::always_inline]] static ValidityWord trueRows(const Values& values, size_t start, size_t count) {
        if constexpr (std::is_same_v<Values, RowValues<CustomBool>>) {
            static_assert(sizeof(CustomBool) == 1, "A boolean row is one flag byte");

            if (count == BITS_PER_WORD) {
                return BitPacking::packFlagBytes(reinterpret_cast<const uint8_t*>(values._values + start));
            }
        }

        ValidityWord rows = 0;

        for (size_t bit = 0; bit < count; bit++) {
            rows |= static_cast<ValidityWord>(values[start + bit]._boolean) << bit;
        }

        return rows;
    }
};

}
