#pragma once

#include <string_view>

namespace fs {

class Path;

class DataDir {
public:
    // Resolve a path the query gave relative to @param dataDir, the one directory a
    // command, a load or a procedure may read or write in. Throws when the path reaches
    // out of it.
    static void resolve(Path& resolved, const Path& dataDir, std::string_view path);
};

}
