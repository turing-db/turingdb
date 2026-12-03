#pragma once

#include <iosfwd>

namespace db {

class TuringDBVersion {
public:
    static void printText(std::ostream& out);
    static void printJson(std::ostream& out);
};

}
