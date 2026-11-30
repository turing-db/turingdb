#pragma once

#include <optional>
#include <stdint.h>

namespace db {

/**
 * @brief Default-initialisable wrapper for std::nullopt_t, for use in @ref
 * ColumnConst<PropertyNull>, the column of the null literal.
 */
struct PropertyNull {
    constexpr PropertyNull() noexcept = default;
    constexpr operator std::nullopt_t() const noexcept { return std::nullopt; }

private:
    // A null in a list or a map takes one value byte. As an empty struct's padding it
    // would be indeterminate, and each copy would send stale memory to the client.
    [[maybe_unused]] uint8_t _zero {0};
};

}
