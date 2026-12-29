#include "DataPart.h"

#include <memory>
#include <numeric>
#include <string>

#include <range/v3/action/sort.hpp>
#include <range/v3/view/enumerate.hpp>
#include <range/v3/view/transform.hpp>

#include "ID.h"
#include "NodeContainer.h"
#include "EdgeContainer.h"
#include "EdgeCounts.h"
#include "DegreeProducts.h"
#include "TuringException.h"
#include "indexers/EdgeIndexer.h"
#include "indexers/StringPropertyIndexer.h"
#include "indexes/StringIndex.h"
#include "metadata/PropertyType.h"
#include "properties/PropertyContainer.h"
#include "statistics/DistinctValueHash.h"
#include "statistics/PropertySketchBuilder.h"
#include "versioning/CommitResult.h"
#include "views/GraphView.h"
#include "reader/GraphReader.h"
#include "writers/DataPartBuilder.h"
#include "JobSystem.h"
#include "JobGroup.h"
#include "Profiler.h"

using namespace db;

namespace rv = ranges::views;
namespace rg = ranges;

DataPart::DataPart(NodeID firstNodeID,
                   EdgeID firstEdgeID,
                   DataPartID id)
    : _firstNodeID(firstNodeID),
    _firstEdgeID(firstEdgeID),
    _id(id),
    _edgeCounts(std::make_unique<EdgeCounts>()),
    _degreeProducts(std::make_unique<DegreeProducts>()),
    _nodeStrPropIdx(std::make_unique<StringPropertyIndexer>()),
    _edgeStrPropIdx(std::make_unique<StringPropertyIndexer>())
    
{
}

DataPart::~DataPart() = default;

CommitResult<void> DataPart::load(const GraphView& view, JobSystem& jobSystem, DataPartBuilder& builder) {
    Profile profile("DataPart::load");

    const auto reader = view.read();

    std::vector<LabelSetHandle>& coreNodeLabelSets = builder.coreNodeLabelSets();
    std::vector<EdgeRecord>& outEdges = builder.edges();
    std::unordered_map<NodeID, LabelSetHandle>& patchNodeLabelSets = builder.patchNodeLabelSets();
    std::unordered_map<EdgeID, EdgeRecord>& patchedEdges = builder.patchedEdges();
    std::unique_ptr<PropertyManager>& nodeProperties = builder.nodeProperties();
    std::unique_ptr<PropertyManager>& edgeProperties = builder.edgeProperties();

    const NodeID firstTmpNodeID = builder.firstNodeID();
    const EdgeID firstTmpEdgeID = builder.firstEdgeID();

    // Storing unknown node labelsets
    for (auto& [nodeID, labelset] : patchNodeLabelSets) {
        labelset = reader.getNodeLabelSet(nodeID);
        if (!labelset.isValid() || !labelset.isStored()) {
            return CommitError::result(CommitErrorType::BAD_PATCH_NODE_LABELSET);
        }
    }

    // Storing temp node IDs to keep track of the sorting mechanism
    std::vector<NodeID>& tmpNodeIDs = builder.getTmpNodeIDs();
    if (tmpNodeIDs.empty()) {
        tmpNodeIDs.resize(coreNodeLabelSets.size());
        std::iota(tmpNodeIDs.begin(), tmpNodeIDs.end(), firstTmpNodeID);
    }

    // Sorting based on the labelset
    rg::sort(rv::zip(coreNodeLabelSets, tmpNodeIDs),
             [](const auto& data1, const auto& data2) {
                 const LabelSetHandle& lset1 = std::get<0>(data1);
                 const LabelSetHandle& lset2 = std::get<0>(data2);
                 return lset1.getID() < lset2.getID();
             });

    _nodes = NodeContainer::create(_firstNodeID, coreNodeLabelSets);
    if (!_nodes) {
        return CommitError::result(CommitErrorType::COULD_NOT_CREATE_NODE_CONTAINER);
    }

    std::unordered_map<NodeID, NodeID> tmpToFinalNodeIDs;
    std::unordered_map<EdgeID, EdgeID> tmpToFinalEdgeIDs;

    // nodeID Mapping
    for (const auto& [i, tmpID] : tmpNodeIDs | rv::enumerate) {
        const NodeID id(_firstNodeID + i);
        tmpToFinalNodeIDs[tmpID] = id;
    }

    // Converting temp to final source/target IDs
    for (auto& out : outEdges) {
        if (out._nodeID >= firstTmpNodeID) {
            out._nodeID = tmpToFinalNodeIDs.at(out._nodeID);
        }
        if (out._otherID >= firstTmpNodeID) {
            out._otherID = tmpToFinalNodeIDs.at(out._otherID);
        }
    }

    // Node properties: Add index*ers* and note properties to *index*
    _nodeProperties = std::move(nodeProperties);
    std::vector<std::pair<PropertyTypeID, PropertyContainer*>> nodesToIndex;
    for (const auto& [ptID, props] : *_nodeProperties) {
        _nodeProperties->addIndexer(ptID);

        if (isDistinctSketched(props->getValueType())) {
            _nodePropertySketches.emplace(ptID, LabelSetSketches {});
        }

        // If the property is string type, we want to index it
        if (props->getValueType() == ValueType::String) {
            nodesToIndex.emplace_back(ptID, props.get());
        }
    }

    // Build indexes for noted node properties.
    // TODO: Async with jobs
    // NOTE: Disabled 11/03/26 due to being inaccessible in v2 CYPHER
#ifndef DISABLE_STRING_INDEX
    _nodeStrPropIdx->buildIndex(nodesToIndex, tmpToFinalNodeIDs);
    _nodeStrPropIdx->setInitialised();
#endif

    JobGroup jobs = jobSystem.newGroup();

    for (const auto& [ptID, props] : *_nodeProperties) {
        jobs.submit<void>([&, ptID, props = props.get()] {
            for (auto& id : props->getMutableIDs()) {
                if (id >= firstTmpNodeID.getValue()) {
                    id = tmpToFinalNodeIDs.at(id.getValue()).getValue();
                }
            }
            for (auto& id : props->nullIds()) {
                if (id >= firstTmpNodeID.getValue()) {
                    id = tmpToFinalNodeIDs.at(id.getValue()).getValue();
                }
            }

            props->sort();

            auto& indexer = _nodeProperties->getIndexer(ptID);
            LabelSetHandle prevLabelset;

            for (const auto& [offset, id] : props->ids() | rv::enumerate) {
                LabelSetHandle labelset = id >= _firstNodeID.getValue()
                                         ? _nodes->getNodeLabelSet(id.getValue())
                                         : patchNodeLabelSets.at(id.getValue());

                auto& info = indexer[labelset];

                if (labelset != prevLabelset) {
                    info.emplace_back(PropertyRange {
                        ._offset = offset,
                        ._count = 0,
                    });
                    prevLabelset = labelset;
                }

                auto& range = info.back();
                range._count++;
            }

            const auto sketchesIt = _nodePropertySketches.find(ptID);
            if (sketchesIt != _nodePropertySketches.end()) {
                PropertySketchBuilder::sketchNodeProperty(*props, indexer, sketchesIt->second);
            }
        });
    }

    jobs.wait();

    // EdgeContainer
    _edges = EdgeContainer::create(_firstNodeID,
                                   _firstEdgeID,
                                   std::move(outEdges),
                                   tmpToFinalEdgeIDs);

    // Edge properties: Add index*ers* and note properties to *index*
    _edgeProperties = std::move(edgeProperties);
    std::vector<std::pair<PropertyTypeID, PropertyContainer*>> edgesToIndex;
    for (const auto& [ptID, props] : *_edgeProperties) {
        _edgeProperties->addIndexer(ptID);

        if (isDistinctSketched(props->getValueType())) {
            _edgePropertySketches.emplace(ptID, EdgeTypeSketches {});
        }

        // If the property is string type, we want to index it
        if (props->getValueType() == ValueType::String) {
            edgesToIndex.emplace_back(ptID, props.get());
        }
    }

    // Build indexes for noted edge properties.
    // TODO: Async with jobs
    // NOTE: Disabled 11/03/26 due to being inaccessible in v2 CYPHER
#ifndef DISABLE_STRING_INDEX
    _edgeStrPropIdx->buildIndex(edgesToIndex, tmpToFinalEdgeIDs);
    _edgeStrPropIdx->setInitialised();
#endif

    for (const auto& [ptID, props] : *_edgeProperties) {
        jobs.submit<void>([&, ptID, props = props.get()] {
            for (auto& id : props->getMutableIDs()) {
                if (id >= firstTmpEdgeID.getValue()) {
                    id = tmpToFinalEdgeIDs.at(id.getValue()).getValue();
                }
            }
            for (auto& id : props->nullIds()) {
                if (id >= firstTmpEdgeID.getValue()) {
                    id = tmpToFinalEdgeIDs.at(id.getValue()).getValue();
                }
            }

            props->sort();

            LabelSetHandle prevLabelset;
            auto& indexer = _edgeProperties->getIndexer(ptID);
            const auto sketchesIt = _edgePropertySketches.find(ptID);
            EdgeTypeSketches* sketches = sketchesIt != _edgePropertySketches.end() ? &sketchesIt->second : nullptr;

            for (const auto& [offset, edgeID] : props->ids() | rv::enumerate) {
                const EdgeRecord& edge = edgeID >= _firstEdgeID.getValue()
                                       ? _edges->get(edgeID.getValue())
                                       : patchedEdges.at(edgeID.getValue());
                const LabelSetHandle labelset = edge._nodeID >= _firstNodeID
                                              ? _nodes->getNodeLabelSet(edge._nodeID)
                                              : patchNodeLabelSets.at(edge._nodeID);

                if (sketches) {
                    PropertySketch& sketch = (*sketches)[edge._edgeTypeID];
                    const uint64_t valueHash = hashDistinctValueAt(*props, offset);
                    sketch.insertHash(valueHash);
                }

                auto& info = indexer[labelset];

                if (labelset != prevLabelset) {
                    info.emplace_back(PropertyRange {
                        ._offset = offset,
                        ._count = 0,
                    });
                    prevLabelset = labelset;
                }

                auto& range = info.back();
                range._count++;
            }

            if (sketches) {
                for (auto& [edgeType, sketch] : *sketches) {
                    sketch.keepMostCommonValues();
                }
            }
        });
    }

    // Edge indexer
    _edgeIndexer = EdgeIndexer::create(*_edges, *_nodes,
                                       builder.patchNodeEdgeDataCount(),
                                       patchNodeLabelSets,
                                       builder.getOutPatchEdgeCount(),
                                       builder.getInPatchEdgeCount());

    _edgeCounts = EdgeCounts::create(*_edgeIndexer, *_nodes);
    _degreeProducts = DegreeProducts::create(*_edges, *_edgeIndexer, *_nodes, view.dataparts());

    jobs.wait();

    _initialized = true;

    return {};
}

NodeID DataPart::getFirstNodeID() const {
    return _nodes->getFirstNodeID();
}

NodeID DataPart::getFirstNodeID(const LabelSetHandle& labelset) const {
    return _nodes->getFirstNodeID(labelset);
}

size_t DataPart::getNodeContainerSize() const {
    return _nodes->size();
}

EdgeID DataPart::getFirstEdgeID() const {
    return _firstEdgeID;
}

size_t DataPart::getEdgeContainerSize() const {
    return _edges->size();
}

bool DataPart::hasNode(NodeID nodeID) const {
    return _nodes->hasEntity(nodeID);
}

bool DataPart::hasEdge(EdgeID edgeID) const {
    return (edgeID - _firstEdgeID) < _edges->size();
}

const StringPropertyIndexer& DataPart::getNodeStrPropIndexer() const {
    if (!_nodeStrPropIdx) {
        throw TuringException("Node String Index was not initialised");
    }
    return *_nodeStrPropIdx;
}

const StringPropertyIndexer& DataPart::getEdgeStrPropIndexer() const {
    if (!_edgeStrPropIdx) {
        throw TuringException("Edge String Index was not initialised");
    }
    return *_edgeStrPropIdx;
}
