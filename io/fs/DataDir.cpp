#include "DataDir.h"

#include <spdlog/fmt/fmt.h>

#include "Path.h"

#include "TuringException.h"

using namespace fs;

void DataDir::resolve(Path& resolved, const Path& dataDir, std::string_view path) {
    resolved = dataDir / path;

    if (!resolved.isSubDirectory(dataDir)) {
        throw TuringException(fmt::format("Invalid file path '{}': it must be relative to '{}'",
                                          path,
                                          dataDir.get()));
    }
}
