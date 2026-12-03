#pragma once

#include "Path.h"

namespace db {

class GraphView;

class StatisticsWriter {
public:
    // Writes the schema and the statistics of the commit @param view reads as JSON
    static void write(const GraphView& view, const fs::Path& path);
};

}
