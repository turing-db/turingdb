#pragma once

#include <string>
#include <string_view>

namespace db {

void writeOperandTypeError(std::string& out, std::string_view symbol, std::string_view left, std::string_view right);

[[noreturn]] void throwOperandTypeError(std::string_view symbol, std::string_view left, std::string_view right);

}
