#include "TokenName.h"

#include <spdlog/fmt/fmt.h>

#include "TuringException.h"

using namespace db;

bool TokenName::isValid(std::string_view name) {
    return !name.empty() && name.find('\0') == std::string_view::npos;
}

void TokenName::getInvalidMessage(std::string_view name, std::string& message) {
    std::string printedName;
    for (const char character : name) {
        if (character == '\0') {
            printedName += "\\0";
        } else {
            printedName += character;
        }
    }

    message = fmt::format("'{}' is not a valid token name. Token names cannot be empty or contain any null-bytes.", printedName);
}

void TokenName::throwIfInvalid(std::string_view name) {
    if (isValid(name)) {
        return;
    }

    std::string message;
    getInvalidMessage(name, message);

    throw TuringException(std::string {message});
}
