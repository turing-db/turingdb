#pragma once

#include "Path.h"

namespace db {

class CardinalityOverrides;
class GraphMetadata;

class PlanOverridesReader {
public:
    // Fills @param overrides from a JSON file naming the labels and edge types of
    // @param metadata: {"nodes": [{"labels", "count"}], "edges": [{"source", "type", "target",
    // "count"}]}, where a null type counts the edges of every type
    static void read(const fs::Path& path, const GraphMetadata& metadata, CardinalityOverrides& overrides);
};

}
