#pragma once

#include <stddef.h>

#include <optional>
#include <unordered_map>

#include "ID.h"
#include "metadata/LabelSet.h"

namespace db {

// Counts the planner reads in place of the graph's: the nodes of a label set, the edges
// from a label set to a label set, of one type or of every type, and the edges a scan of the
// out-edge or in-edge index walks under a label set. An empty label set matches every node.
class CardinalityOverrides {
public:
    struct EdgeKey {
        LabelSet _source;
        std::optional<EdgeTypeID> _edgeType;
        LabelSet _target;

        bool operator==(const EdgeKey& other) const;

        struct Hash {
            size_t operator()(const EdgeKey& key) const;
        };
    };

    using NodeCounts = std::unordered_map<LabelSet, size_t>;
    using EdgeCounts = std::unordered_map<EdgeKey, size_t, EdgeKey::Hash>;

    CardinalityOverrides();
    ~CardinalityOverrides();

    void setNodeCount(const LabelSet& labels, size_t count);
    void setEdgeCount(const EdgeKey& key, size_t count);
    void setOutIndexedEdgeCount(const LabelSet& labels, size_t count);
    void setInIndexedEdgeCount(const LabelSet& labels, size_t count);

    bool findNodeCount(const LabelSet& labels, size_t& count) const;
    bool findEdgeCount(const EdgeKey& key, size_t& count) const;
    bool findOutIndexedEdgeCount(const LabelSet& labels, size_t& count) const;
    bool findInIndexedEdgeCount(const LabelSet& labels, size_t& count) const;

    bool namesLabelSet(const LabelSet& labels) const;

    const NodeCounts& getNodeCounts() const { return _nodeCounts; }
    const EdgeCounts& getEdgeCounts() const { return _edgeCounts; }

private:
    NodeCounts _nodeCounts;
    EdgeCounts _edgeCounts;
    std::unordered_map<LabelSet, size_t> _outIndexedEdgeCounts;
    std::unordered_map<LabelSet, size_t> _inIndexedEdgeCounts;
};

}
