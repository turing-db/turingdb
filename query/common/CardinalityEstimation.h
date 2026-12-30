#pragma once

#include "views/GraphView.h"
#include "metadata/LabelSet.h"
#include "datapart/DegreeProducts.h"

#include "CardinalityOverrides.h"

namespace db {

class CardinalityEstimation {
public:
    explicit CardinalityEstimation(GraphView graphView);
    CardinalityEstimation(GraphView graphView, const CardinalityOverrides& overrides);
    CardinalityEstimation(GraphView graphView, const CardinalityOverrides&& overrides) = delete;

    const GraphMetadata& getMetadata() const { return _graphView.metadata(); }

    // Estimate number of nodes matching a label set.
    // Returns total node count if labelset is empty.
    size_t estimateNodeCount(const LabelSet& labelset) const;

    // The edges of the graph, deleted ones left out.
    size_t estimateEdgeCount() const;

    // The edges, of every type or of @p edgeType, from a node carrying every label of
    // @p source to one carrying every label of @p target, deleted ones left out.
    size_t estimateEdgeCount(const LabelSet& source, const LabelSet& target) const;
    size_t estimateEdgeCount(const LabelSet& source, EdgeTypeID edgeType, const LabelSet& target) const;

    // The sum over the nodes carrying every label of @p labels of their degree in the edges
    // @p first selects times their degree in the edges @p second selects.
    size_t estimateDegreeProducts(const LabelSet& labels, const DegreeSelection& first, const DegreeSelection& second) const;

    // The edges from (to) a node carrying every label of @p labelset, deleted ones left out.
    size_t estimateOutEdgeCount(const LabelSet& labelset) const;
    size_t estimateInEdgeCount(const LabelSet& labelset) const;

    // The distinct values of @p ptID on the nodes carrying every label of @p labelset
    size_t estimateDistinctNodeValues(const LabelSet& labelset, PropertyTypeID ptID) const;

    // The nodes carrying every label of @p labelset that hold a value of @p ptID
    size_t estimateNodesWithProperty(const LabelSet& labelset, PropertyTypeID ptID) const;

    // The nodes carrying every label of @p labelset whose value of @p ptID hashes to @p valueHash
    size_t estimateNodesWithPropertyValue(const LabelSet& labelset, PropertyTypeID ptID, uint64_t valueHash) const;

    // Whether an override names @p labels, so a count about it may not be the graph's
    bool isOverridden(const LabelSet& labels) const;

    bool isDegreeProductsOverridden(const LabelSet& labels, const DegreeSelection& first, const DegreeSelection& second) const;

private:
    GraphView _graphView;
    const CardinalityOverrides* _overrides {nullptr};

    bool findNodeOverride(const LabelSet& labels, size_t& count) const;
    bool findEdgeOverride(const LabelSet& source,
                          std::optional<EdgeTypeID> edgeType,
                          const LabelSet& target,
                          size_t& count) const;
    bool findDegreeProductsOverride(const LabelSet& labels,
                                    const DegreeSelection& first,
                                    const DegreeSelection& second,
                                    size_t& sum) const;
};
}
