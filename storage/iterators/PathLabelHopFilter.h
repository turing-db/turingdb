#pragma once

#include <span>
#include <stddef.h>

#include "PartDirectory.h"
#include "PathHopFilter.h"
#include "metadata/LabelSetHandle.h"
#include "ID.h"

namespace db {

class PendingAdjacency;

// The hop predicate of a pattern that asks each hop's end node for labels and nothing else,
// read off the node's label set. With matchable false a label is absent from the schema, so
// no hop passes.
class PathLabelHopFilter : public PathHopFilter {
public:
    PathLabelHopFilter(const PartDirectory* parts,
                       const LabelSet& labels,
                       bool matchable,
                       const PendingAdjacency* pendingAdjacency);
    ~PathLabelHopFilter() override;

    size_t filter(std::span<PathHopFrame> frames,
                  std::span<NodeID> candidateNodes,
                  std::span<EdgeID> candidateEdges) override;

private:
    const PartDirectory* _parts {nullptr};
    LabelSetHandle _labels;
    bool _matchable {true};
    const PendingAdjacency* _pendingAdjacency {nullptr};

    LabelSetHandle labelSetOf(NodeID node) const;
};

}
