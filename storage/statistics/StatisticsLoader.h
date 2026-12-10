#pragma once

#include "Path.h"

namespace db {

class CommitStatistics;
class GraphMetadata;

class StatisticsLoader {
public:
    // Fills an empty @param metadata with the schema of a file StatisticsWriter wrote, and
    // @param statistics with its counts, which name the label sets of @param metadata.
    // An invalid file changes neither
    static void load(const fs::Path& path, GraphMetadata& metadata, CommitStatistics& statistics);
};

}
