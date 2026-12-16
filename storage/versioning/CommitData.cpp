#include "CommitData.h"

#include <algorithm>
#include <span>
#include <type_traits>
#include <vector>

#include "datapart/DataPart.h"
#include "properties/PropertyContainer.h"
#include "properties/PropertyManager.h"

using namespace db;

namespace {

template <TypedInternalID IDT>
const PropertyManager& getProperties(const DataPart& part) {
    if constexpr (std::is_same_v<IDT, NodeID>) {
        return part.nodeProperties();
    } else {
        return part.edgeProperties();
    }
}

template <TypedInternalID IDT>
size_t getFirstID(const DataPart& part) {
    if constexpr (std::is_same_v<IDT, NodeID>) {
        return part.getFirstNodeID().getValue();
    } else {
        return part.getFirstEdgeID().getValue();
    }
}

template <TypedInternalID IDT>
size_t getEndID(const DataPart& part) {
    if constexpr (std::is_same_v<IDT, NodeID>) {
        return getFirstID<IDT>(part) + part.getNodeContainerSize();
    } else {
        return getFirstID<IDT>(part) + part.getEdgeContainerSize();
    }
}

bool holdsValue(std::span<const PropertyContainer* const> newestFirst, EntityID entityID) {
    for (const PropertyContainer* container : newestFirst) {
        if (container->hasEntry(entityID)) {
            return container->has(entityID);
        }
    }

    return false;
}

template <TypedInternalID IDT>
void countOverwrites(DataPartSpan parts,
                     size_t firstPart,
                     const TombstoneSet<IDT>* parentTombstones,
                     PropertyCounts& stale) {
    std::vector<const PropertyContainer*> olderContainers;

    for (size_t partIndex = firstPart; partIndex < parts.size(); partIndex++) {
        const DataPart& part = *parts[partIndex];
        const size_t firstID = getFirstID<IDT>(part);

        for (const auto& [ptID, container] : getProperties<IDT>(part)) {
            olderContainers.clear();
            for (size_t olderIndex = partIndex; olderIndex > 0; olderIndex--) {
                const PropertyManager& olderProperties = getProperties<IDT>(*parts[olderIndex - 1]);
                const auto olderIt = olderProperties.find(ptID);
                if (olderIt != olderProperties.end()) {
                    olderContainers.push_back(olderIt->second.get());
                }
            }

            size_t staleEntries = 0;

            const auto countStaleEntry = [&](EntityID entityID, bool isValue) {
                if (entityID.getValue() >= firstID) {
                    return;
                }

                const bool isDeletedByParent = parentTombstones && parentTombstones->contains(IDT {entityID.getValue()});
                if (isDeletedByParent) {
                    staleEntries += isValue ? 1 : 0;
                } else if (holdsValue(olderContainers, entityID)) {
                    staleEntries++;
                }
            };

            for (const EntityID entityID : container->ids()) {
                countStaleEntry(entityID, true);
            }

            for (const EntityID entityID : container->nullIds()) {
                countStaleEntry(entityID, false);
            }

            stale.add(ptID, staleEntries);
        }
    }
}

template <TypedInternalID IDT>
void countDeletes(DataPartSpan parts,
                  const TombstoneSet<IDT>& tombstones,
                  const TombstoneSet<IDT>* parentTombstones,
                  PropertyCounts& stale) {
    std::vector<PropertyTypeID> resolved;

    for (const IDT id : tombstones) {
        if (parentTombstones && parentTombstones->contains(id)) {
            continue;
        }

        const EntityID entityID {id.getValue()};
        resolved.clear();

        for (size_t partIndex = parts.size(); partIndex > 0; partIndex--) {
            const DataPart& part = *parts[partIndex - 1];
            if (id.getValue() >= getEndID<IDT>(part)) {
                continue;
            }

            for (const auto& [ptID, container] : getProperties<IDT>(part)) {
                const bool isResolved = std::ranges::find(resolved, ptID) != resolved.end();
                if (isResolved || !container->hasEntry(entityID)) {
                    continue;
                }

                resolved.push_back(ptID);

                if (container->has(entityID)) {
                    stale.add(ptID, 1);
                }
            }
        }
    }
}

}

void CommitData::countStaleProperties(const CommitData* parent) {
    const DataPartSpan parts = allDataparts();

    if (parent) {
        _staleNodeProperties = parent->_staleNodeProperties;
        _staleEdgeProperties = parent->_staleEdgeProperties;
    } else {
        _staleNodeProperties = PropertyCounts {};
        _staleEdgeProperties = PropertyCounts {};
    }

    const Tombstones::NodeTombstones* parentNodeTombstones = parent ? &parent->_tombstones.nodeTombstones() : nullptr;
    const Tombstones::EdgeTombstones* parentEdgeTombstones = parent ? &parent->_tombstones.edgeTombstones() : nullptr;

    const size_t firstOwnPart = parent ? parts.size() - commitDataparts().size() : 0;
    countOverwrites<NodeID>(parts, firstOwnPart, parentNodeTombstones, _staleNodeProperties);
    countOverwrites<EdgeID>(parts, firstOwnPart, parentEdgeTombstones, _staleEdgeProperties);

    const Tombstones& tombstones = _tombstones;
    countDeletes<NodeID>(parts, tombstones.nodeTombstones(), parentNodeTombstones, _staleNodeProperties);
    countDeletes<EdgeID>(parts, tombstones.edgeTombstones(), parentEdgeTombstones, _staleEdgeProperties);

    _statistics.resetPropertyStatistics();
}

void CommitData::forgetStatistics() {
    _branchingCache.clear();
    _statistics.reset();
}
