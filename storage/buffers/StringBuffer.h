#pragma once

#include <stddef.h>

#include <span>
#include <string_view>

#include "SpanBuffer.h"

namespace db {

class StringBuffer final : public SpanBuffer<char, std::string_view> {
public:
    std::string_view concatenate(std::string_view a, std::string_view b);

    std::string_view insert(std::string_view str);

    std::span<char> allocate(size_t size);

    // Room for size characters past the last string, for one written before it is known whether
    // it is kept: commit keeps the first size characters as a string, and room not committed
    // adds nothing
    std::span<char> reserve(size_t size);
    std::string_view commit(size_t size);
};

}
