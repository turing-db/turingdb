#pragma once

#include <mutex>

#include "datapart/DataPartSpan.h"
#include "datapart/DegreeProducts.h"
#include "datapart/EdgeCounts.h"
#include "indexers/LabelSetIndexer.h"

namespace db {

class Tombstones;

// The statistics of a commit: the node counts per label set, the edge counts and the degree
// products of its parts summed, the nodes and edges its tombstones delete taken out of the
// counts, though not of the products, which would need each node's degrees. A commit still
// being built gains parts and tombstones after it is first read, so the sums are taken again
// once it holds a number of either they were not taken on.
class CommitStatistics {
public:
    CommitStatistics();
    ~CommitStatistics();

    CommitStatistics(const CommitStatistics&) = delete;
    CommitStatistics(CommitStatistics&&) = delete;
    CommitStatistics& operator=(const CommitStatistics&) = delete;
    CommitStatistics& operator=(CommitStatistics&&) = delete;

    size_t countNodes(DataPartSpan parts, const Tombstones& tombstones, const LabelSetHandle& labels);
    size_t countOutEdges(DataPartSpan parts, const Tombstones& tombstones, const LabelSetHandle& labels);
    size_t countInEdges(DataPartSpan parts, const Tombstones& tombstones, const LabelSetHandle& labels);

    size_t countEdges(DataPartSpan parts,
                      const Tombstones& tombstones,
                      const LabelSetHandle& source,
                      const LabelSetHandle& target);

    size_t countEdges(DataPartSpan parts,
                      const Tombstones& tombstones,
                      const LabelSetHandle& source,
                      EdgeTypeID edgeType,
                      const LabelSetHandle& target);

    size_t sumDegreeProducts(DataPartSpan parts,
                             const Tombstones& tombstones,
                             const LabelSetHandle& labels,
                             const DegreeSelection& first,
                             const DegreeSelection& second);

private:
    std::mutex _mutex;
    LabelSetIndexer<size_t> _nodeCounts;
    LabelSetIndexer<size_t> _outEdgeCounts;
    LabelSetIndexer<size_t> _inEdgeCounts;
    EdgeCounts _edgeCounts;
    DegreeProductIndex _degreeProducts;
    size_t _nodeCountsDatapartCount {0};
    size_t _deletedNodeCount {0};
    bool _areNodeCountsSummed {false};
    size_t _edgeStatisticsDatapartCount {0};
    size_t _deletedEdgeCount {0};
    bool _areEdgeStatisticsSummed {false};

    void sumNodeCountsIfStale(DataPartSpan parts, const Tombstones& tombstones);
    void sumEdgeStatisticsIfStale(DataPartSpan parts, const Tombstones& tombstones);
    void sumEndpointCounts();
};

}
