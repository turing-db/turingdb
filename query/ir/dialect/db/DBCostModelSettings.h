#pragma once

#include <stddef.h>

namespace mlir::db {

struct CostModelSettings {
    // fuse_hash_join keeps a cross product of fewer pairs than _smallCartesianThreshold. Under a
    // LIMIT of at most _maxLimitForValueHashJoinHeuristic, the product stops early while the hash
    // join reads both sides whole, so it also keeps one whose larger side holds more than the
    // LIMIT times _valueHashJoinLimitRatio.
    size_t _smallCartesianThreshold {100000};
    size_t _valueHashJoinLimitRatio {200};
    size_t _maxLimitForValueHashJoinHeuristic {10000};

    // System R's share of rows a predicate keeps (Selinger et al., 1979): the graph counts
    // nodes per label set and edges per end, but no value per property.
    double _rangeSelectivity {1.0 / 3.0};
    double _membershipSelectivityCeiling {0.5};

    // PostgreSQL's share of rows a pattern match keeps in a column it holds no statistics of
    // (DEFAULT_MATCH_SEL), for STARTS WITH, ENDS WITH and CONTAINS
    double _stringMatchSelectivity {0.005};

    // PostgreSQL's count of distinct values in a column it holds no statistics of
    // (DEFAULT_NUM_DISTINCT): as many as the rows, up to this many, and two in a boolean one
    double _defaultDistinctValues {200};
    double _booleanDistinctValues {2};

    // What the db level puts on rows it cannot count - the figure the v2 planner reads a
    // yielded item at.
    double _uncountableRows {10};

    // RowCostOpInterface's scale, on which a comparison of two scalar columns costs 1. A
    // membership test compares the value with each element of the list.
    double _storageReadRowCost {10.0};
    double _stringTestRowCost {3.0};
    double _membershipElementRowCost {5.0};
    double _containerBuildRowCost {15.0};
    double _vectorFunctionRowCost {40.0};

    // What a row pays to have its key numbered in the table of a dependent join, on that
    // scale: 35 ns measured, against 16 ns for a property read.
    double _keyLookupRowCost {22.0};

    // An edge a hop reads, on that scale: 1.9 ns measured on reactome for a hop testing its type
    // and making no row.
    double _skippedEdgeCost {1.2};

    // An edge of the hop's types whose other end the hop reads to test its labels, on that scale:
    // 4.0 times a skipped edge, measured on reactome.
    double _labelTestedEdgeCost {4.8};

    // A filter on RowCostOpInterface's scale. It reads its mask on every row it tests and copies
    // each column it carries on every row it keeps. Its fixed cost per chunk, spread over the rows
    // of a full one, keeps a stage from paying for itself on rows the stages before it all but emptied.
    double _filterRowCost {1.0};
    double _filterCopyCost {1.0};
    double _filterStageCost {0.05};

    // The estimate counts rows and edges read rather than time, and a walk off the written root
    // reads the nodes after its first hop out of their order, so a pattern moves off the root
    // the query wrote only when another start costs this much less
    double _rerootGainFactor {1.3};
};

}
