#pragma once

#include <memory>

#include "ID.h"
#include "metadata/LabelSetHandle.h"
#include "metadata/SupportedType.h"
#include "metadata/PropertyType.h"
#include "statistics/PropertySketches.h"
#include "versioning/CommitResult.h"
#include "versioning/DataPartID.h"

namespace db {

class DataPartInfoLoader;
class EdgeContainer;
class NodeContainer;
class PropertyManager;
class DataPartBuilder;
class GraphView;
class GraphReader;
class EdgeIndexer;
class EdgeCounts;
class DegreeProducts;
class DataPartLoader;
class DataPartRebaser;
class JobSystem;
class StringIndex;

template <SupportedType T>
class TypedPropertyContainer;

class PropertyContainer;
class StringPropertyIndexer;

class DataPart {
public:
    DataPart(NodeID firstNodeID,
             EdgeID firstEdgeID,
             DataPartID id = DataPartID::create());

    DataPart(const DataPart&) = delete;
    DataPart& operator=(const DataPart&) = delete;
    DataPart(DataPart&&) = delete;
    DataPart& operator=(DataPart&&) = delete;
    ~DataPart();

    CommitResult<void> load(const GraphView&, JobSystem&, DataPartBuilder&);

    DataPartID getID() const { return _id; }

    NodeID getFirstNodeID() const;
    NodeID getFirstNodeID(const LabelSetHandle& labelset) const;
    EdgeID getFirstEdgeID() const;

    /**
     * @brief Returns the total number of nodes stored in @ref _nodes.
     * @detail Does not decrement the count for any nodes which are implicitly deleted by
     * an owning Commit's Tombstones
     */
    size_t getNodeContainerSize() const;

    /**
     * @brief Returns the total number of edges stored in @ref _edges.
     * @detail Does not decrement the count for any edges which are implicitly deleted by
     * an owning Commit's Tombstones
     */
    size_t getEdgeContainerSize() const;

    bool hasNode(NodeID nodeID) const;
    bool hasEdge(EdgeID edgeID) const;

    const NodeContainer& nodes() const { return *_nodes; }
    const PropertyManager& nodeProperties() const { return *_nodeProperties; }
    const PropertyManager& edgeProperties() const { return *_edgeProperties; }
    const EdgeContainer& edges() const { return *_edges; }
    const EdgeIndexer& edgeIndexer() const { return *_edgeIndexer; }
    const EdgeCounts& edgeCounts() const { return *_edgeCounts; }
    const DegreeProducts& degreeProducts() const { return *_degreeProducts; }
    const NodePropertySketches& nodePropertySketches() const { return _nodePropertySketches; }
    const EdgePropertySketches& edgePropertySketches() const { return _edgePropertySketches; }
    const StringPropertyIndexer& getNodeStrPropIndexer() const;
    const StringPropertyIndexer& getEdgeStrPropIndexer() const;

private:
    friend DataPartInfoLoader;
    friend GraphReader;
    friend DataPartLoader;
    friend DataPartRebaser;

    bool _initialized {false};
    NodeID _firstNodeID {0};
    EdgeID _firstEdgeID {0};

    const DataPartID _id {0};

    std::unique_ptr<NodeContainer> _nodes;
    std::unique_ptr<EdgeContainer> _edges;
    std::unique_ptr<PropertyManager> _nodeProperties;
    std::unique_ptr<PropertyManager> _edgeProperties;
    std::unique_ptr<EdgeIndexer> _edgeIndexer;
    std::unique_ptr<EdgeCounts> _edgeCounts;
    std::unique_ptr<DegreeProducts> _degreeProducts;
    std::unique_ptr<StringPropertyIndexer> _nodeStrPropIdx;
    std::unique_ptr<StringPropertyIndexer> _edgeStrPropIdx;
    NodePropertySketches _nodePropertySketches;
    EdgePropertySketches _edgePropertySketches;
};

}
