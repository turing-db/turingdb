#pragma once

#include <vector>

#include "ID.h"
#include "metadata/LabelSet.h"

namespace db {
class GraphMetadata;
class GraphReader;
}

namespace turing::test {

// Appends the empty label set, which every node matches, then every label set the graph holds
void collectLabelSets(const db::GraphMetadata& metadata, std::vector<db::LabelSet>& labelSets);

// Returns the edge from source to target, or an invalid id if the graph holds none
db::EdgeID findEdge(const db::GraphReader& reader, db::NodeID source, db::NodeID target);

}
