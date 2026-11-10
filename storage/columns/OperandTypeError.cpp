#include "OperandTypeError.h"

#include <spdlog/fmt/bundled/format.h>

#include "TuringException.h"

using namespace db;

namespace {

constexpr std::string_view OPERAND_TYPE_ERROR = "Operands are not valid and compatible types for '{}': '{}' and '{}'";

}

void db::writeOperandTypeError(std::string& out, std::string_view symbol, std::string_view left, std::string_view right) {
    out = fmt::format(fmt::runtime(OPERAND_TYPE_ERROR), symbol, left, right);
}

void db::throwOperandTypeError(std::string_view symbol, std::string_view left, std::string_view right) {
    throw TuringException(fmt::format(fmt::runtime(OPERAND_TYPE_ERROR), symbol, left, right));
}
