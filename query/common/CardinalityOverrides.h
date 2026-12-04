#pragma once

#include <stddef.h>

#include <optional>
#include <unordered_map>
#include <vector>

#include "ID.h"
#include "datapart/DegreeProducts.h"
#include "metadata/LabelSet.h"

namespace db {

// Counts the planner reads in place of the graph's: the nodes of a label set, the live edges
// from a label set to a label set, of one type or of every type, the edges a scan of a label
// set's out-edge or in-edge index walks, deleted ones included, and the degree products of a
// label set. An empty label set matches every node.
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

    // A selection of typed degrees, its types sorted and none kept when it selects every type
    struct DegreeKey {
        std::vector<EdgeTypeID> _edgeTypes;
        bool _isEveryType {false};
        bool _isOut {true};

        bool operator==(const DegreeKey& other) const;
        bool operator<(const DegreeKey& other) const;
    };

    // A sum of degree products is the same whichever selection comes first, so the key holds
    // the lesser one first
    struct DegreeProductKey {
        LabelSet _labels;
        DegreeKey _first;
        DegreeKey _second;

        bool operator==(const DegreeProductKey& other) const;

        struct Hash {
            size_t operator()(const DegreeProductKey& key) const;
        };
    };

    CardinalityOverrides();
    ~CardinalityOverrides();

    void setNodeCount(const LabelSet& labels, size_t count);
    void setEdgeCount(const EdgeKey& key, size_t count);
    void setOutEdgeCount(const LabelSet& labels, size_t count);
    void setInEdgeCount(const LabelSet& labels, size_t count);
    void setDegreeProducts(const LabelSet& labels, const DegreeSelection& first, const DegreeSelection& second, size_t sum);

    bool findNodeCount(const LabelSet& labels, size_t& count) const;
    bool findEdgeCount(const EdgeKey& key, size_t& count) const;
    bool findOutEdgeCount(const LabelSet& labels, size_t& count) const;
    bool findInEdgeCount(const LabelSet& labels, size_t& count) const;
    bool findDegreeProducts(const LabelSet& labels, const DegreeSelection& first, const DegreeSelection& second, size_t& sum) const;

private:
    std::unordered_map<LabelSet, size_t> _nodeCounts;
    std::unordered_map<EdgeKey, size_t, EdgeKey::Hash> _edgeCounts;
    std::unordered_map<LabelSet, size_t> _outEdgeCounts;
    std::unordered_map<LabelSet, size_t> _inEdgeCounts;
    std::unordered_map<DegreeProductKey, size_t, DegreeProductKey::Hash> _degreeProducts;
};

}
