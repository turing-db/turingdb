#pragma once

#include <mutex>
#include <vector>

#include "datapart/DataPartSpan.h"
#include "datapart/DegreeProducts.h"
#include "datapart/EdgeCounts.h"
#include "indexers/LabelSetIndexer.h"
#include "versioning/PropertyStatistics.h"

namespace db {

class Tombstones;

struct LabelSetCount {
    LabelSetHandle _labelSet;
    size_t _count {0};
};

// What a commit's statistics hold, apart from what they derive from it
struct CommitStatisticsCounts {
    std::vector<LabelSetCount> _nodeCounts;
    std::vector<EdgeCount> _edgeCounts;
    std::vector<DegreeProduct> _degreeProducts;
};

// The statistics of a commit: the node counts per label set, the edge counts and the degree
// products of its parts summed, the nodes and edges its tombstones delete taken out of the
// counts, though not of the products, which would need each node's degrees. A commit still
// being built gains parts and tombstones after it is first read, so the sums are taken again
// once it holds a number of either they were not taken on. A rebase replaces them and can
// keep both numbers, so it resets the sums.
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

    size_t countNodeProperties(DataPartSpan parts,
                               const PropertyCounts& staleNodeProperties,
                               const PropertyCounts& staleEdgeProperties,
                               PropertyTypeID ptID);

    size_t countNodeProperties(DataPartSpan parts,
                               const PropertyCounts& staleNodeProperties,
                               const PropertyCounts& staleEdgeProperties,
                               const LabelSetHandle& labels,
                               PropertyTypeID ptID);

    size_t countEdgeProperties(DataPartSpan parts,
                               const PropertyCounts& staleNodeProperties,
                               const PropertyCounts& staleEdgeProperties,
                               PropertyTypeID ptID);

    size_t estimateDistinctNodeValues(DataPartSpan parts,
                                      const PropertyCounts& staleNodeProperties,
                                      const PropertyCounts& staleEdgeProperties,
                                      const LabelSetHandle& labels,
                                      PropertyTypeID ptID);

    size_t estimateDistinctEdgeValues(DataPartSpan parts,
                                      const PropertyCounts& staleNodeProperties,
                                      const PropertyCounts& staleEdgeProperties,
                                      EdgeTypeID edgeType,
                                      PropertyTypeID ptID);

    size_t estimateDistinctEdgeValues(DataPartSpan parts,
                                      const PropertyCounts& staleNodeProperties,
                                      const PropertyCounts& staleEdgeProperties,
                                      PropertyTypeID ptID);

    void getMostCommonNodeValues(DataPartSpan parts,
                                 const PropertyCounts& staleNodeProperties,
                                 const PropertyCounts& staleEdgeProperties,
                                 const LabelSetHandle& labels,
                                 PropertyTypeID ptID,
                                 MostCommonValues& values);

    void getMostCommonEdgeValues(DataPartSpan parts,
                                 const PropertyCounts& staleNodeProperties,
                                 const PropertyCounts& staleEdgeProperties,
                                 EdgeTypeID edgeType,
                                 PropertyTypeID ptID,
                                 MostCommonValues& values);

    void getMostCommonEdgeValues(DataPartSpan parts,
                                 const PropertyCounts& staleNodeProperties,
                                 const PropertyCounts& staleEdgeProperties,
                                 PropertyTypeID ptID,
                                 MostCommonValues& values);

    size_t estimateNodesWithValue(DataPartSpan parts,
                                  const PropertyCounts& staleNodeProperties,
                                  const PropertyCounts& staleEdgeProperties,
                                  const LabelSetHandle& labels,
                                  PropertyTypeID ptID,
                                  uint64_t valueHash);

    size_t estimateEdgesWithValue(DataPartSpan parts,
                                  const PropertyCounts& staleNodeProperties,
                                  const PropertyCounts& staleEdgeProperties,
                                  EdgeTypeID edgeType,
                                  PropertyTypeID ptID,
                                  uint64_t valueHash);

    size_t estimateEdgesWithValue(DataPartSpan parts,
                                  const PropertyCounts& staleNodeProperties,
                                  const PropertyCounts& staleEdgeProperties,
                                  PropertyTypeID ptID,
                                  uint64_t valueHash);

    void getCounts(DataPartSpan parts, const Tombstones& tombstones, CommitStatisticsCounts& counts);

    // Takes @param counts as the sums of no part and no tombstone, for statistics read off
    // a file with no graph beside them
    void load(const CommitStatisticsCounts& counts);

    void reset();
    void resetPropertyStatistics();

private:
    std::mutex _mutex;
    LabelSetIndexer<size_t> _nodeCounts;
    LabelSetIndexer<size_t> _outEdgeCounts;
    LabelSetIndexer<size_t> _inEdgeCounts;
    EdgeCounts _edgeCounts;
    DegreeProductIndex _degreeProducts;
    size_t _nodeTotal {0};
    size_t _nodeCountsDatapartCount {0};
    size_t _deletedNodeCount {0};
    bool _areNodeCountsSummed {false};
    size_t _edgeStatisticsDatapartCount {0};
    size_t _deletedEdgeCount {0};
    bool _areEdgeStatisticsSummed {false};
    PropertyStatistics _propertyStatistics;
    size_t _propertyStatisticsDatapartCount {0};
    bool _arePropertyStatisticsSummed {false};

    void sumNodeCountsIfStale(DataPartSpan parts, const Tombstones& tombstones);
    void sumEdgeStatisticsIfStale(DataPartSpan parts, const Tombstones& tombstones);
    void sumEndpointCounts();
    void sumNodeTotal();
    void sumPropertyStatisticsIfStale(DataPartSpan parts,
                                      const PropertyCounts& staleNodeProperties,
                                      const PropertyCounts& staleEdgeProperties);
};

}
