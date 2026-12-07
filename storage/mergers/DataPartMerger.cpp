#include "DataPartMerger.h"

#include <range/v3/view/enumerate.hpp>
#include <spdlog/fmt/fmt.h>

#include "datapart/DataPart.h"
#include "writers/DataPartBuilder.h"
#include "versioning/CommitBuilder.h"
#include "datapart/EdgeContainer.h"
#include "datapart/NodeContainer.h"
#include "versioning/TombstoneRanges.h"
#include "metadata/PropertyTypeDispatcher.h"
#include "properties/PropertyManager.h"
#include "reader/GraphReader.h"
#include "versioning/VersionControlException.h"

#include "ID.h"
#include "BioAssert.h"

using namespace db;
namespace rg = ranges;
namespace rv = rg::views;

namespace {

// Adds to @param rewritten the entities of older dataparts that @param container holds an
// entry for, a value or a null: the ones below @param firstOwnID
void collectRewrittenEntities(const PropertyContainer& container, uint64_t firstOwnID, std::unordered_set<EntityID>& rewritten) {
    for (const std::vector<EntityID>* ids : {&container.ids(), &container.nullIds()}) {
        for (const EntityID id : *ids) {
            if (id.getValue() < firstOwnID) {
                rewritten.insert(id);
            }
        }
    }
}

}

DataPartMerger::DataPartMerger(const CommitData* commitData,
                               MetadataBuilder& metadataBuilder)
    : _graphView(commitData),
    _metadataBuilder(metadataBuilder)
{
}

std::unique_ptr<DataPartBuilder> DataPartMerger::merge(DataPartSpan dataParts) const {
    const auto& graphReader = _graphView.read();
    const auto& tombstones = _graphView.tombstones();

    const size_t nodeCount = graphReader.getNodeCount();
    const size_t edgeCount = graphReader.getEdgeCount();

    std::unique_ptr<DataPartBuilder> datapartBuilder = DataPartBuilder::prepareMerge(_metadataBuilder);

    std::vector<LabelSetHandle>& labelSets = datapartBuilder->coreNodeLabelSets();
    std::vector<EdgeRecord>& edges = datapartBuilder->edges();
    PropertyManager& nodePropertyManager = *datapartBuilder->nodeProperties();
    PropertyManager& edgePropertyManager = *datapartBuilder->edgeProperties();

    // nodeIDVal will let us keep track of the current NodeID we are on
    // we can use this to check the tombstones as well as build the custom
    // tmpNodeIDs vector we will pass to datapart::load()
    std::vector<NodeID>& nodeVector = datapartBuilder->getTmpNodeIDs();
    NodeID nodeIDVal(0);

    nodeVector.reserve(nodeCount);
    labelSets.reserve(nodeCount);
    edges.resize(edgeCount);

    // Map to store the number of entries for each property
    std::unordered_map<PropertyTypeID, size_t> _nodePropertiesCount;
    std::unordered_map<PropertyTypeID, size_t> _edgePropertiesCount;

    // Maps to store the ranges of the property container to keep in every datapart
    std::vector<std::unordered_map<PropertyTypeID, TombstoneRanges>> nodeRangesPerPart(dataParts.size());
    std::vector<std::unordered_map<PropertyTypeID, TombstoneRanges>> edgeRangesPerPart(dataParts.size());

    // We keep a set emptyProperties to skip if they do not have values left
    // after deletion
    std::unordered_set<PropertyTypeID> emptyNodeProperties;
    std::unordered_set<PropertyTypeID> emptyEdgeProperties;
    // Loop over all the dataparts and count the number of values of each property (skippping tombstones)
    // We also caculate and store the ranges of the container to keep in this loop
    //
    // Across dataparts the latest write of a property wins, a null included. The dataparts
    // are walked newest first, so each keeps only the entries no newer one wrote again.
    std::unordered_map<PropertyTypeID, std::unordered_set<EntityID>> rewrittenNodes;
    std::unordered_map<PropertyTypeID, std::unordered_set<EntityID>> rewrittenEdges;

    for (size_t partIndex = dataParts.size(); partIndex-- > 0;) {
        const auto& dataPart = dataParts[partIndex];
        const uint64_t firstNodeID = dataPart->getFirstNodeID().getValue();
        const uint64_t firstEdgeID = dataPart->getFirstEdgeID().getValue();

        for (const auto& [propertyID, propertyContainer] : dataPart->nodeProperties()) {
            std::unordered_set<EntityID>& rewritten = rewrittenNodes[propertyID];
            const auto [it, inserted] = nodeRangesPerPart[partIndex].emplace(propertyID, tombstones);
            auto& tombstoneRanges = it->second;

            tombstoneRanges.populateRanges<NodeID>(propertyContainer->ids(), rewritten);
            _nodePropertiesCount[propertyID] += tombstoneRanges.getNumRemainingEntities();

            collectRewrittenEntities(*propertyContainer, firstNodeID, rewritten);
        }

        for (const auto& [propertyID, propertyContainer] : dataPart->edgeProperties()) {
            std::unordered_set<EntityID>& rewritten = rewrittenEdges[propertyID];
            const auto [it, inserted] = edgeRangesPerPart[partIndex].emplace(propertyID, tombstones);
            auto& tombstoneRanges = it->second;

            tombstoneRanges.populateRanges<EdgeID>(propertyContainer->ids(), rewritten);
            _edgePropertiesCount[propertyID] += tombstoneRanges.getNumRemainingEntities();

            collectRewrittenEntities(*propertyContainer, firstEdgeID, rewritten);
        }
    }

    const auto& prevMetadata = _graphView.metadata();
    size_t edgeContainerOffset = 0;

    // Loop Over The Dataparts and Start Merging Containers
    for (const auto& [idx, dataPart] : dataParts | rv::enumerate) {
        // Create labelSets pointing to the current commits metatdata.
        // As the nodeIDs of the original dataPart span are sorted in order, when we insert the
        // labelSets into the new dataPart they follow an ascending insertion nodeID order -
        // this follows the pattern expected by dataPart::load() and will allow us to directly copy
        // other datapart containers without needing to map the nodeIDs.
        for (const auto& nodeRecord : dataPart->nodes().records()) {
            if (!tombstones.containsNode(nodeIDVal)) {
                labelSets.emplace_back(*prevMetadata.labelsets().getValue(nodeRecord._labelset.getID()));
                nodeVector.push_back(nodeIDVal);
            }
            ++nodeIDVal;
        }

        // Copy Edges as-is (using the tombstone ranges), (as mentioned above)the nodeIDs referred to by the edges
        // follow the insertion order of the labelSets above - so these can be sorted by dataPart::load().
        TombstoneRanges deletedEdges(tombstones);
        deletedEdges.populateRanges(dataPart->edges()._outEdges);
        for (const auto& [start, size] : deletedEdges) {
            std::memcpy(edges.data() + edgeContainerOffset, dataPart->edges()._outEdges.data() + start, size * sizeof(EdgeRecord));
            edgeContainerOffset += size;
        }

        // Go over all the existing node properties and copy them into the single datapart's node container. Similar to the edges the nodeIDs here
        // follow the order of insertion of the labelsets so they will be sorted appropriately in the load() function.
        for (const auto& [propertyID, propertyContainer] : dataPart->nodeProperties()) {
            if (emptyNodeProperties.contains(propertyID)) {
                continue;
            }
            const auto process = [&]<SupportedType Type> {
                if constexpr (std::is_same_v<Type, types::String>) {
                    if (!nodePropertyManager.hasPropertyType(propertyID)) {
                        if (_nodePropertiesCount[propertyID] == 0) {
                            emptyNodeProperties.insert(propertyID);
                            return;
                        }
                        nodePropertyManager.registerPropertyType<types::String>(propertyID);

                        auto& propertyContainer = nodePropertyManager.getMutableContainer<types::String>(propertyID);
                        propertyContainer._values._views.resize(_nodePropertiesCount[propertyID]);
                        propertyContainer.getMutableIDs().resize(_nodePropertiesCount[propertyID]);

                        // Re-use for offsets;
                        _nodePropertiesCount[propertyID] = 0;
                    }

                    auto& oldContainer = propertyContainer->cast<types::String>();
                    auto& newContainer = nodePropertyManager.getMutableContainer<types::String>(propertyID);

                    // since the string_view values are just copied into another string_view on the sort
                    // we can just copy the id's and the corresponding string_view that still point to
                    // the string buckets in the unmerged datapart commit. This data is guaranteed to
                    // exist until our merged datapart is fully created. This allows us to avoid unecessary
                    // copies of all the strings, and avoid having to do some not-so-nice pointer transalations

                    const TombstoneRanges& deletedNodeIDs = nodeRangesPerPart.at(idx).at(propertyID);
                    for (const auto& [start, size] : deletedNodeIDs) {
                        std::memcpy(newContainer._values._views.data() + _nodePropertiesCount[propertyID],
                                    oldContainer._values._views.data() + start,
                                    (size * sizeof(std::string_view)));
                        std::memcpy(newContainer.getMutableIDs().data() + _nodePropertiesCount[propertyID],
                                    oldContainer.ids().data() + start,
                                    (size * sizeof(EntityID)));
                        _nodePropertiesCount[propertyID] += size;
                    }

                } else if constexpr (std::is_same_v<Type, types::Embedding>) {
                    const TombstoneRanges& keptRanges = nodeRangesPerPart.at(idx).at(propertyID);
                    if (keptRanges.getNumRemainingEntities() == 0) {
                        return;
                    }

                    auto& oldContainer = propertyContainer->cast<types::Embedding>();
                    const size_t dimension = getEmbeddingDimension(propertyID, oldContainer.getRawContainer());

                    if (!nodePropertyManager.hasPropertyType(propertyID)) {
                        nodePropertyManager.registerEmbeddingPropertyType(propertyID, dimension);

                        auto& newEmbContainer = nodePropertyManager.getMutableContainer<types::Embedding>(propertyID);
                        newEmbContainer._values._views.resize(_nodePropertiesCount[propertyID]);
                        newEmbContainer.getMutableIDs().resize(_nodePropertiesCount[propertyID]);

                        // Re-use for offsets;
                        _nodePropertiesCount[propertyID] = 0;
                    }

                    auto& newContainer = nodePropertyManager.getMutableContainer<types::Embedding>(propertyID);

                    for (const auto& [start, size] : keptRanges) {
                        std::memcpy(newContainer._values._views.data() + _nodePropertiesCount[propertyID],
                                    oldContainer._values._views.data() + start,
                                    (size * sizeof(std::span<const float>)));
                        std::memcpy(newContainer.getMutableIDs().data() + _nodePropertiesCount[propertyID],
                                    oldContainer.ids().data() + start,
                                    (size * sizeof(EntityID)));
                        _nodePropertiesCount[propertyID] += size;
                    }

                } else if constexpr (std::is_same_v<Type, types::List>) {
                    if (!nodePropertyManager.hasPropertyType(propertyID)) {
                        if (_nodePropertiesCount[propertyID] == 0) {
                            emptyNodeProperties.insert(propertyID);
                            return;
                        }
                        nodePropertyManager.registerPropertyType<types::List>(propertyID);

                        auto& propertyContainer = nodePropertyManager.getMutableContainer<types::List>(propertyID);
                        propertyContainer._values._views.resize(_nodePropertiesCount[propertyID]);
                        propertyContainer.getMutableIDs().resize(_nodePropertiesCount[propertyID]);

                        // Re-use for offsets;
                        _nodePropertiesCount[propertyID] = 0;
                    }

                    auto& oldContainer = propertyContainer->cast<types::List>();
                    auto& newContainer = nodePropertyManager.getMutableContainer<types::List>(propertyID);

                    const TombstoneRanges& keptRanges = nodeRangesPerPart.at(idx).at(propertyID);
                    for (const auto& [start, size] : keptRanges) {
                        std::memcpy(newContainer._values._views.data() + _nodePropertiesCount[propertyID],
                                    oldContainer._values._views.data() + start,
                                    (size * sizeof(ListView)));
                        std::memcpy(newContainer.getMutableIDs().data() + _nodePropertiesCount[propertyID],
                                    oldContainer.ids().data() + start,
                                    (size * sizeof(EntityID)));
                        _nodePropertiesCount[propertyID] += size;
                    }

                } else if constexpr (std::is_same_v<Type, types::Map>) {
                    if (!nodePropertyManager.hasPropertyType(propertyID)) {
                        if (_nodePropertiesCount[propertyID] == 0) {
                            emptyNodeProperties.insert(propertyID);
                            return;
                        }
                        nodePropertyManager.registerPropertyType<types::Map>(propertyID);

                        auto& propertyContainer = nodePropertyManager.getMutableContainer<types::Map>(propertyID);
                        propertyContainer._values._views.resize(_nodePropertiesCount[propertyID]);
                        propertyContainer.getMutableIDs().resize(_nodePropertiesCount[propertyID]);

                        // Re-use for offsets;
                        _nodePropertiesCount[propertyID] = 0;
                    }

                    auto& oldContainer = propertyContainer->cast<types::Map>();
                    auto& newContainer = nodePropertyManager.getMutableContainer<types::Map>(propertyID);

                    const TombstoneRanges& keptRanges = nodeRangesPerPart.at(idx).at(propertyID);
                    for (const auto& [start, size] : keptRanges) {
                        std::memcpy(newContainer._values._views.data() + _nodePropertiesCount[propertyID],
                                    oldContainer._values._views.data() + start,
                                    (size * sizeof(MapView)));
                        std::memcpy(newContainer.getMutableIDs().data() + _nodePropertiesCount[propertyID],
                                    oldContainer.ids().data() + start,
                                    (size * sizeof(EntityID)));
                        _nodePropertiesCount[propertyID] += size;
                    }

                } else {
                    if (!nodePropertyManager.hasPropertyType(propertyID)) {
                        if (_nodePropertiesCount[propertyID] == 0) {
                            emptyNodeProperties.insert(propertyID);
                            return;
                        }
                        nodePropertyManager.registerPropertyType<Type>(propertyID);

                        auto& propertyContainer = nodePropertyManager.getMutableContainer<Type>(propertyID);
                        propertyContainer.values().resize(_nodePropertiesCount[propertyID]);
                        propertyContainer.getMutableIDs().resize(_nodePropertiesCount[propertyID]);

                        // Re-use for offsets;
                        _nodePropertiesCount[propertyID] = 0;
                    }

                    auto& oldContainer = propertyContainer->cast<Type>();
                    auto& newContainer = nodePropertyManager.getMutableContainer<Type>(propertyID);

                    const TombstoneRanges& deletedNodeIDs = nodeRangesPerPart.at(idx).at(propertyID);
                    for (const auto& [start, size] : deletedNodeIDs) {
                        std::memcpy(newContainer.values().data() + _nodePropertiesCount[propertyID],
                                    oldContainer.values().data() + start,
                                    (size * sizeof(typename Type::Primitive)));
                        std::memcpy(newContainer.getMutableIDs().data() + _nodePropertiesCount[propertyID],
                                    oldContainer.ids().data() + start,
                                    (size * sizeof(EntityID)));
                        _nodePropertiesCount[propertyID] += size;
                    }
                }
            };
            PropertyTypeDispatcher {propertyContainer->getValueType()}.execute(process);
        }

        // copy over the edge properties
        for (const auto& [propertyID, propertyContainer] : dataPart->edgeProperties()) {
            if (emptyEdgeProperties.contains(propertyID)) {
                continue;
            }

            const auto process = [&]<SupportedType Type> {
                if constexpr (std::is_same_v<Type, types::String>) {
                    if (!edgePropertyManager.hasPropertyType(propertyID)) {
                        if (_edgePropertiesCount[propertyID] == 0) {
                            emptyEdgeProperties.insert(propertyID);
                            return;
                        }

                        edgePropertyManager.registerPropertyType<types::String>(propertyID);

                        auto& propertyContainer = edgePropertyManager.getMutableContainer<types::String>(propertyID);
                        propertyContainer._values._views.resize(_edgePropertiesCount[propertyID]);
                        propertyContainer.getMutableIDs().resize(_edgePropertiesCount[propertyID]);

                        // Re-use for offsets;
                        _edgePropertiesCount[propertyID] = 0;
                    }

                    auto& oldContainer = propertyContainer->cast<types::String>();
                    auto& newContainer = edgePropertyManager.getMutableContainer<types::String>(propertyID);

                    const TombstoneRanges& deletedEdgeIDs = edgeRangesPerPart.at(idx).at(propertyID);
                    for (const auto& [start, size] : deletedEdgeIDs) {
                        std::memcpy(newContainer._values._views.data() + _edgePropertiesCount[propertyID],
                                    oldContainer._values._views.data() + start,
                                    (size * sizeof(std::string_view)));
                        std::memcpy(newContainer.getMutableIDs().data() + _edgePropertiesCount[propertyID],
                                    oldContainer.ids().data() + start,
                                    (size * sizeof(EntityID)));
                        _edgePropertiesCount[propertyID] += size;
                    }

                } else if constexpr (std::is_same_v<Type, types::Embedding>) {
                    const TombstoneRanges& keptRanges = edgeRangesPerPart.at(idx).at(propertyID);
                    if (keptRanges.getNumRemainingEntities() == 0) {
                        return;
                    }

                    auto& oldContainer = propertyContainer->cast<types::Embedding>();
                    const size_t dimension = getEmbeddingDimension(propertyID, oldContainer.getRawContainer());

                    if (!edgePropertyManager.hasPropertyType(propertyID)) {
                        edgePropertyManager.registerEmbeddingPropertyType(propertyID, dimension);

                        auto& newEmbContainer = edgePropertyManager.getMutableContainer<types::Embedding>(propertyID);
                        newEmbContainer._values._views.resize(_edgePropertiesCount[propertyID]);
                        newEmbContainer.getMutableIDs().resize(_edgePropertiesCount[propertyID]);

                        // Re-use for offsets;
                        _edgePropertiesCount[propertyID] = 0;
                    }

                    auto& newContainer = edgePropertyManager.getMutableContainer<types::Embedding>(propertyID);

                    for (const auto& [start, size] : keptRanges) {
                        std::memcpy(newContainer._values._views.data() + _edgePropertiesCount[propertyID],
                                    oldContainer._values._views.data() + start,
                                    (size * sizeof(std::span<const float>)));
                        std::memcpy(newContainer.getMutableIDs().data() + _edgePropertiesCount[propertyID],
                                    oldContainer.ids().data() + start,
                                    (size * sizeof(EntityID)));
                        _edgePropertiesCount[propertyID] += size;
                    }

                } else if constexpr (std::is_same_v<Type, types::List>) {
                    if (!edgePropertyManager.hasPropertyType(propertyID)) {
                        if (_edgePropertiesCount[propertyID] == 0) {
                            emptyEdgeProperties.insert(propertyID);
                            return;
                        }
                        edgePropertyManager.registerPropertyType<types::List>(propertyID);

                        auto& propertyContainer = edgePropertyManager.getMutableContainer<types::List>(propertyID);
                        propertyContainer._values._views.resize(_edgePropertiesCount[propertyID]);
                        propertyContainer.getMutableIDs().resize(_edgePropertiesCount[propertyID]);

                        // Re-use for offsets;
                        _edgePropertiesCount[propertyID] = 0;
                    }

                    auto& oldContainer = propertyContainer->cast<types::List>();
                    auto& newContainer = edgePropertyManager.getMutableContainer<types::List>(propertyID);

                    const TombstoneRanges& keptRanges = edgeRangesPerPart.at(idx).at(propertyID);
                    for (const auto& [start, size] : keptRanges) {
                        std::memcpy(newContainer._values._views.data() + _edgePropertiesCount[propertyID],
                                    oldContainer._values._views.data() + start,
                                    (size * sizeof(ListView)));
                        std::memcpy(newContainer.getMutableIDs().data() + _edgePropertiesCount[propertyID],
                                    oldContainer.ids().data() + start,
                                    (size * sizeof(EntityID)));
                        _edgePropertiesCount[propertyID] += size;
                    }

                } else if constexpr (std::is_same_v<Type, types::Map>) {
                    if (!edgePropertyManager.hasPropertyType(propertyID)) {
                        if (_edgePropertiesCount[propertyID] == 0) {
                            emptyEdgeProperties.insert(propertyID);
                            return;
                        }
                        edgePropertyManager.registerPropertyType<types::Map>(propertyID);

                        auto& propertyContainer = edgePropertyManager.getMutableContainer<types::Map>(propertyID);
                        propertyContainer._values._views.resize(_edgePropertiesCount[propertyID]);
                        propertyContainer.getMutableIDs().resize(_edgePropertiesCount[propertyID]);

                        // Re-use for offsets;
                        _edgePropertiesCount[propertyID] = 0;
                    }

                    auto& oldContainer = propertyContainer->cast<types::Map>();
                    auto& newContainer = edgePropertyManager.getMutableContainer<types::Map>(propertyID);

                    const TombstoneRanges& keptRanges = edgeRangesPerPart.at(idx).at(propertyID);
                    for (const auto& [start, size] : keptRanges) {
                        std::memcpy(newContainer._values._views.data() + _edgePropertiesCount[propertyID],
                                    oldContainer._values._views.data() + start,
                                    (size * sizeof(MapView)));
                        std::memcpy(newContainer.getMutableIDs().data() + _edgePropertiesCount[propertyID],
                                    oldContainer.ids().data() + start,
                                    (size * sizeof(EntityID)));
                        _edgePropertiesCount[propertyID] += size;
                    }

                } else {
                    if (!edgePropertyManager.hasPropertyType(propertyID)) {
                        if (_edgePropertiesCount[propertyID] == 0) {
                            emptyEdgeProperties.insert(propertyID);
                            return;
                        }
                        edgePropertyManager.registerPropertyType<Type>(propertyID);

                        auto& propertyContainer = edgePropertyManager.getMutableContainer<Type>(propertyID);
                        propertyContainer.values().resize(_edgePropertiesCount[propertyID]);
                        propertyContainer.getMutableIDs().resize(_edgePropertiesCount[propertyID]);

                        // Re-use for offsets;
                        _edgePropertiesCount[propertyID] = 0;
                    }
                    auto& oldContainer = propertyContainer->cast<Type>();
                    auto& newContainer = edgePropertyManager.getMutableContainer<Type>(propertyID);

                    const TombstoneRanges& deletedEdgeIDs = edgeRangesPerPart.at(idx).at(propertyID);
                    for (const auto& [start, size] : deletedEdgeIDs) {
                        std::memcpy(newContainer.values().data() + _edgePropertiesCount[propertyID],
                                    oldContainer.values().data() + start,
                                    (size * sizeof(typename Type::Primitive)));
                        std::memcpy(newContainer.getMutableIDs().data() + _edgePropertiesCount[propertyID],
                                    oldContainer.ids().data() + start,
                                    (size * sizeof(EntityID)));
                        _edgePropertiesCount[propertyID] += size;
                    }
                }
            };
            PropertyTypeDispatcher {propertyContainer->getValueType()}.execute(process);
        }
    }

    return datapartBuilder;
}

size_t DataPartMerger::getEmbeddingDimension(PropertyTypeID propertyID, const EmbeddingContainer& partValues) const {
    const GraphMetadata& metadata = _graphView.metadata();
    const PropertyTypeMap& propertyTypes = metadata.propTypes();

    const std::optional<size_t> dimension = propertyTypes.getEmbeddingDimension(propertyID);
    bioassert(dimension.has_value(), "A data part holds embeddings of a property whose dimension is not fixed");

    const size_t partDimension = partValues.getDimension();
    if (partDimension != *dimension) {
        const std::optional<std::string_view> name = propertyTypes.getName(propertyID);

        throw VersionControlException(fmt::format("Cannot merge the data parts: embedding property '{}' has dimension {} and a data part holds embeddings of dimension {}",
                                                  name.value_or(""),
                                                  *dimension,
                                                  partDimension));
    }

    return *dimension;
}
