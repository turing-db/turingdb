#pragma once

#include <optional>

#include "ID.h"
#include "views/EdgeView.h"
#include "views/GraphView.h"
#include "datapart/DegreeProducts.h"
#include "iterators/GetPropertiesWithNullIterator.h"
#include "iterators/GetInEdgesIterator.h"
#include "iterators/GetEdgesIterator.h"
#include "iterators/GetNodeViewsIterator.h"
#include "iterators/GetOutEdgesIterator.h"
#include "iterators/ScanEdgesIterator.h"
#include "iterators/ScanEdgePropertiesIterator.h"
#include "iterators/ScanInEdgesByTargetLabelIterator.h"
#include "iterators/ScanNodePropertiesIterator.h"
#include "iterators/ScanNodePropertiesByLabelIterator.h"
#include "iterators/ScanNodesByLabelIterator.h"
#include "iterators/ScanNodesIterator.h"
#include "iterators/ScanOutEdgesBySourceLabelIterator.h"
#include "iterators/GetEdgeTypesIterator.h"
#include "iterators/GetNodeLabelSetIterator.h"
#include "iterators/MatchLabelSetIterator.h"

namespace db {

class MostCommonValues;

class GraphReader {
public:
    explicit GraphReader(const GraphView& view)
        : _view(view)
    {
    }

    explicit GraphReader(const CommitData* data)
        : _view(data)
    {
    }

    bool isValid() const {
        return _view.isValid();
    }

    [[nodiscard]] const GraphMetadata& getMetadata() const;

    /**
     * @brief Returns the total number of nodes which were ever allocated and visible to
     * @ref _view.
     * @detail Does not decrement the count based on how many nodes are implicitly deleted
     * by any Commit's Tombstones.
     */
    [[nodiscard]] size_t getTotalNodesAllocated() const;

    /**
     * @brief Returns the total number of edges which were ever allocated and visible to
     * @ref _view.
     * @detail Does not decrement the count based on how many edges are implicitly deleted
     * by any Commit's Tombstones.
     */
    [[nodiscard]] size_t getTotalEdgesAllocated() const;

    /**
     * @brief Returns the number of nodes in the graph which are not marked as implicitly
     * deleted by the presence of a tombstone.
     */
    [[nodiscard]] size_t getNodeCount() const;

    /**
     * @brief Returns the number of edges in the graph which are not marked as implicitly
     * deleted by the presence of a tombstone.
     */
    [[nodiscard]] size_t getEdgeCount() const;

    [[nodiscard]] const GraphView& getView() const { return _view; }
    [[nodiscard]] DataPartSpan dataparts() const { return _view.dataparts(); }
    [[nodiscard]] const EdgeRecord* getEdge(EdgeID edgeID) const;
    [[nodiscard]] LabelSetHandle getNodeLabelSet(NodeID nodeID) const;
    [[nodiscard]] size_t getNodeCountMatchingLabelset(const LabelSetHandle& labelset) const;

    /**
     * @brief Returns the number of edges, of every type or of @p edgeType, from a node
     * matching @p source to a node matching @p target, none that a tombstone deleted.
     */
    [[nodiscard]] size_t getEdgeCount(const LabelSetHandle& source, const LabelSetHandle& target) const;
    [[nodiscard]] size_t getEdgeCount(const LabelSetHandle& source,
                                      EdgeTypeID edgeType,
                                      const LabelSetHandle& target) const;

    /**
     * @brief Returns the sum over the nodes matching @p labels of their degree in the edges
     * @p first selects times their degree in the edges @p second selects, pairs of one edge
     * left out, deleted edges included.
     */
    [[nodiscard]] size_t sumDegreeProducts(const LabelSetHandle& labels,
                                           const DegreeSelection& first,
                                           const DegreeSelection& second) const;

    /**
     * @brief Returns the number of nodes matching @p labelset which hold property @p
     * propertyTypeID, counting each node once and none that a tombstone deleted.
     * @detail A node written twice holds the property in two data parts; only the newest
     * entry stands for it.
     */
    [[nodiscard]] size_t getNodeCountWithProperty(const LabelSetHandle& labelset,
                                                  PropertyTypeID propertyTypeID) const;
    [[nodiscard]] size_t getDatapartCount() const;
    [[nodiscard]] size_t getNodePropertyCount(PropertyTypeID ptID) const;
    [[nodiscard]] size_t getEdgePropertyCount(PropertyTypeID ptID) const;
    [[nodiscard]] size_t getDistinctNodePropertyValues(const LabelSetHandle& labelset, PropertyTypeID ptID) const;
    [[nodiscard]] size_t getDistinctEdgePropertyValues(EdgeTypeID edgeType, PropertyTypeID ptID) const;
    [[nodiscard]] size_t getDistinctEdgePropertyValues(PropertyTypeID ptID) const;
    void getMostCommonNodePropertyValues(const LabelSetHandle& labelset, PropertyTypeID ptID, MostCommonValues& values) const;
    void getMostCommonEdgePropertyValues(EdgeTypeID edgeType, PropertyTypeID ptID, MostCommonValues& values) const;
    void getMostCommonEdgePropertyValues(PropertyTypeID ptID, MostCommonValues& values) const;
    [[nodiscard]] size_t estimateNodesWithPropertyValue(const LabelSetHandle& labelset, PropertyTypeID ptID, uint64_t valueHash) const;
    [[nodiscard]] size_t estimateEdgesWithPropertyValue(EdgeTypeID edgeType, PropertyTypeID ptID, uint64_t valueHash) const;
    [[nodiscard]] size_t estimateEdgesWithPropertyValue(PropertyTypeID ptID, uint64_t valueHash) const;
    [[nodiscard]] NodeView getNodeView(NodeID id) const;
    [[nodiscard]] EdgeView getEdgeView(EdgeID id) const;
    [[nodiscard]] EdgeTypeID getEdgeTypeID(EdgeID edgeID) const;
    [[nodiscard]] GetNodeLabelSetRange getNodeLabelSets(const ColumnNodeIDs* inputNodeIDs) const;
    [[nodiscard]] GetEdgeTypesRange getEdgeTypes(const ColumnEdgeIDs* inputEdgeIDs) const;
    [[nodiscard]] GetNodeViewsRange getNodeViews(const ColumnNodeIDs* inputNodeIDs) const;
    [[nodiscard]] GetOutEdgesRange getOutEdges(const ColumnNodeIDs* inputNodeIDs) const;
    [[nodiscard]] GetInEdgesRange getInEdges(const ColumnNodeIDs* inputNodeIDs) const;
    [[nodiscard]] GetEdgesRange getEdges(const ColumnNodeIDs* inputNodeIDs) const;
    [[nodiscard]] ScanEdgesRange scanOutEdges() const;
    [[nodiscard]] ScanNodesRange scanNodes() const;
    [[nodiscard]] ScanNodesByLabelRange scanNodesByLabel(const LabelSetHandle& labelset) const;
    [[nodiscard]] ScanOutEdgesBySourceLabelRange scanOutEdgesBySourceLabel(const LabelSetHandle& labelset) const;
    [[nodiscard]] ScanInEdgesByTargetLabelRange scanInEdgesByTargetLabel(const LabelSetHandle& labelset) const;
    [[nodiscard]] MatchLabelSetIterator matchLabelSets(const LabelSetHandle& labelSet) const;
    [[nodiscard]] bool nodeHasProperty(PropertyTypeID ptID, NodeID nodeID) const;
    [[nodiscard]] bool graphHasNode(NodeID nodeID) const;
    [[nodiscard]] bool graphHasEdge(EdgeID edgeID) const;
    [[nodiscard]] bool nodeIsDeleted(NodeID nodeID) const;
    [[nodiscard]] bool edgeIsDeleted(EdgeID edgeID) const;

    bool isNodeProperty(PropertyTypeID ptID) const;
    bool isEdgeProperty(PropertyTypeID ptID) const;

    template <SupportedType T>
    [[nodiscard]] std::optional<const typename T::Primitive*> tryGetNodeProperty(PropertyTypeID ptID,
                                                                                 NodeID nodeID) const;

    template <SupportedType T>
    [[nodiscard]] std::optional<const typename T::Primitive*> tryGetEdgeProperty(PropertyTypeID ptID,
                                                                                 EdgeID edgeID) const;

    template <SupportedType T>
    [[nodiscard]] ScanNodePropertiesRange<T> scanNodeProperties(PropertyTypeID ptID) const {
        return ScanNodePropertiesRange<T>(_view, ptID);
    }

    template <SupportedType T>
    [[nodiscard]] ScanEdgePropertiesRange<T> scanEdgeProperties(PropertyTypeID ptID) const {
        return ScanEdgePropertiesRange<T>(_view, ptID);
    }

    template <SupportedType T>
    [[nodiscard]] ScanNodePropertiesByLabelRange<T> scanNodePropertiesByLabel(PropertyTypeID ptID,
                                                                              const LabelSetHandle& labelset) const {
        return ScanNodePropertiesByLabelRange<T>(_view, ptID, labelset);
    }

    template <SupportedType T>
    [[nodiscard]] GetNodePropertiesWithNullRange<T> getNodePropertiesWithNull(PropertyTypeID ptID,
                                                                              const ColumnNodeIDs* inputNodeIDs) const {
        return GetNodePropertiesWithNullRange<T>(_view, ptID, inputNodeIDs);
    }

    template <SupportedType T>
    [[nodiscard]] GetEdgePropertiesWithNullRange<T> getEdgePropertiesWithNull(PropertyTypeID ptID,
                                                                              const ColumnEdgeIDs* inputEdgeIDs) const {
        return GetEdgePropertiesWithNullRange<T>(_view, ptID, inputEdgeIDs);
    }

private:
    GraphView _view;
};

}
