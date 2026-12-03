#include "GraphTestUtils.h"

#include "datapart/EdgeRecord.h"
#include "metadata/GraphMetadata.h"
#include "reader/GraphReader.h"

using namespace db;

void turing::test::collectLabelSets(const GraphMetadata& metadata, std::vector<LabelSet>& labelSets) {
    labelSets.emplace_back();
    for (const LabelSetMap::Pair& pair : metadata.labelsets()) {
        labelSets.push_back(*pair._value);
    }
}

EdgeID turing::test::findEdge(const GraphReader& reader, NodeID source, NodeID target) {
    for (const EdgeRecord& edge : reader.scanOutEdges()) {
        if (edge._nodeID == source && edge._otherID == target) {
            return edge._edgeID;
        }
    }

    return EdgeID {};
}
