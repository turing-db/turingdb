#pragma once

#include <stddef.h>

#include <optional>
#include <unordered_map>
#include <vector>

#include "ID.h"
#include "datapart/DegreeProducts.h"
#include "metadata/LabelSet.h"

namespace db {

// Counts the planner reads in place of the graph's: the nodes of a label set, the edges
// from a label set to a label set, of one type or of every type, and the edges a scan of the
// out-edge or in-edge index walks under a label set, and the degree products of a label set.
// An empty label set matches every node.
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

    // A DegreeSelection that owns its edge types, sorted and each once, so it names a set
    struct DegreeKey {
        std::vector<EdgeTypeID> _edgeTypes;
        bool _isEveryType {false};
        bool _isOut {true};

        bool operator==(const DegreeKey& other) const;
    };

    struct DegreeProductKey {
        LabelSet _labels;
        DegreeKey _first;
        DegreeKey _second;

        bool operator==(const DegreeProductKey& other) const;

        struct Hash {
            size_t operator()(const DegreeProductKey& key) const;
        };
    };

    using NodeCounts = std::unordered_map<LabelSet, size_t>;
    using EdgeCounts = std::unordered_map<EdgeKey, size_t, EdgeKey::Hash>;
    using DegreeProductSums = std::unordered_map<DegreeProductKey, size_t, DegreeProductKey::Hash>;

    CardinalityOverrides();
    ~CardinalityOverrides();

    void setNodeCount(const LabelSet& labels, size_t count);
    void setEdgeCount(const EdgeKey& key, size_t count);
    void setOutIndexedEdgeCount(const LabelSet& labels, size_t count);
    void setInIndexedEdgeCount(const LabelSet& labels, size_t count);

    // The sum of a pair is the sum of the swapped pair, so this replaces both
    void setDegreeProducts(const LabelSet& labels, const DegreeSelection& first, const DegreeSelection& second, size_t sum);

    bool findNodeCount(const LabelSet& labels, size_t& count) const;
    bool findEdgeCount(const EdgeKey& key, size_t& count) const;
    bool findOutIndexedEdgeCount(const LabelSet& labels, size_t& count) const;
    bool findInIndexedEdgeCount(const LabelSet& labels, size_t& count) const;
    bool findDegreeProducts(const LabelSet& labels, const DegreeSelection& first, const DegreeSelection& second, size_t& sum) const;

    bool namesLabelSet(const LabelSet& labels) const;

    const NodeCounts& getNodeCounts() const { return _nodeCounts; }
    const EdgeCounts& getEdgeCounts() const { return _edgeCounts; }
    const DegreeProductSums& getDegreeProductSums() const { return _degreeProductSums; }

private:
    NodeCounts _nodeCounts;
    EdgeCounts _edgeCounts;
    std::unordered_map<LabelSet, size_t> _outIndexedEdgeCounts;
    std::unordered_map<LabelSet, size_t> _inIndexedEdgeCounts;
    DegreeProductSums _degreeProductSums;

    static void combineDegreeHash(size_t& seed, const DegreeKey& degree);
    static void fillDegreeKey(const DegreeSelection& degree, DegreeKey& key);
    static void fillDegreeProductKey(const LabelSet& labels,
                                     const DegreeSelection& first,
                                     const DegreeSelection& second,
                                     DegreeProductKey& key);
};

}
