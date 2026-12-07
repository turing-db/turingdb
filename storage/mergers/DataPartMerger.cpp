#include "DataPartMerger.h"

#include <algorithm>
#include <span>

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

template <SupportedType T>
auto& DataPartMerger::getMutableValues(TypedPropertyContainer<T>& container) {
    if constexpr (TrivialSupportedType<T>) {
        return container.values();
    } else {
        return container._values._views;
    }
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

    // Number of values of each property left by the tombstones, and copied so far
    PropertyCounts keptNodeCounts;
    PropertyCounts keptEdgeCounts;
    PropertyCounts mergedNodeCounts;
    PropertyCounts mergedEdgeCounts;

    // Maps to store the ranges of the property container to keep in every datapart
    std::vector<PropertyRanges> nodeRangesPerPart(dataParts.size());
    std::vector<PropertyRanges> edgeRangesPerPart(dataParts.size());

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
            keptNodeCounts[propertyID] += tombstoneRanges.getNumRemainingEntities();

            collectRewrittenEntities(*propertyContainer, firstNodeID, rewritten);
        }

        for (const auto& [propertyID, propertyContainer] : dataPart->edgeProperties()) {
            std::unordered_set<EntityID>& rewritten = rewrittenEdges[propertyID];
            const auto [it, inserted] = edgeRangesPerPart[partIndex].emplace(propertyID, tombstones);
            auto& tombstoneRanges = it->second;

            tombstoneRanges.populateRanges<EdgeID>(propertyContainer->ids(), rewritten);
            keptEdgeCounts[propertyID] += tombstoneRanges.getNumRemainingEntities();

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

        mergeProperties(dataPart->nodeProperties(),
                        nodeRangesPerPart.at(idx),
                        keptNodeCounts,
                        mergedNodeCounts,
                        nodePropertyManager);
        mergeProperties(dataPart->edgeProperties(),
                        edgeRangesPerPart.at(idx),
                        keptEdgeCounts,
                        mergedEdgeCounts,
                        edgePropertyManager);
    }

    return datapartBuilder;
}

void DataPartMerger::mergeProperties(const PropertyManager& partProperties,
                                     const PropertyRanges& keptRanges,
                                     const PropertyCounts& keptCounts,
                                     PropertyCounts& mergedCounts,
                                     PropertyManager& mergedProperties) const {
    for (const auto& [propertyID, propertyContainer] : partProperties) {
        const TombstoneRanges& partKeptRanges = keptRanges.at(propertyID);
        if (partKeptRanges.getNumRemainingEntities() == 0) {
            continue;
        }

        const auto process = [&]<SupportedType Type> {
            const TypedPropertyContainer<Type>& partContainer = propertyContainer->cast<Type>();
            const bool registered = mergedProperties.hasPropertyType(propertyID);

            if constexpr (std::is_same_v<Type, types::Embedding>) {
                const size_t dimension = getEmbeddingDimension(propertyID, partContainer.getRawContainer());
                if (!registered) {
                    mergedProperties.registerEmbeddingPropertyType(propertyID, dimension);
                }
            } else if (!registered) {
                mergedProperties.registerPropertyType<Type>(propertyID);
            }

            TypedPropertyContainer<Type>& mergedContainer = mergedProperties.getMutableContainer<Type>(propertyID);
            auto& mergedValues = getMutableValues(mergedContainer);
            std::vector<EntityID>& mergedIDs = mergedContainer.getMutableIDs();

            if (!registered) {
                const size_t keptCount = keptCounts.at(propertyID);
                mergedValues.resize(keptCount);
                mergedIDs.resize(keptCount);
            }

            // Values held as views are copied as views: they still point into the
            // unmerged data parts, which must outlive the merged one.
            const std::span<const typename Type::Primitive> partValues = partContainer.all();
            const std::vector<EntityID>& partIDs = partContainer.ids();

            size_t& mergedCount = mergedCounts[propertyID];
            for (const auto& [start, size] : partKeptRanges) {
                std::copy_n(partValues.begin() + start, size, mergedValues.begin() + mergedCount);
                std::copy_n(partIDs.begin() + start, size, mergedIDs.begin() + mergedCount);
                mergedCount += size;
            }
        };

        PropertyTypeDispatcher {propertyContainer->getValueType()}.execute(process);
    }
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
