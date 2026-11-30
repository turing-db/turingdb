#pragma once

#include <string>
#include <string_view>

namespace db {

// A label, an edge type and a property key are token names. As in Neo4j, a token name is
// not empty and holds no null byte. A key inside a map value is not a token name.
class TokenName {
public:
    static bool isValid(std::string_view name);

    static void getInvalidMessage(std::string_view name, std::string& message);

    static void throwIfInvalid(std::string_view name);
};

}
