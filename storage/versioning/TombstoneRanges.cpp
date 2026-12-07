#include "TombstoneRanges.h"

#include "BioAssert.h"
#include "datapart/EdgeRecord.h"
#include "versioning/Tombstones.h"

using namespace db;

namespace {

// Appends to @param ranges the runs of entries that @param isDropped lets through, out of
// @param entryCount, and returns how many entries they hold
template <typename IsDropped>
size_t appendKeptRanges(size_t entryCount, const IsDropped& isDropped, NonDeletedRanges& ranges) {
    size_t keptCount = 0;
    size_t entry = 0;

    while (entry < entryCount) {
        if (isDropped(entry)) {
            entry++;
            continue;
        }

        const size_t start = entry;
        while (entry < entryCount && !isDropped(entry)) {
            entry++;
        }

        ranges.emplace_back(start, entry - start);
        keptCount += entry - start;
    }

    return keptCount;
}

}

TombstoneRanges::TombstoneRanges(const Tombstones& tombstones)
    :_tombstones(tombstones)
{
}

void TombstoneRanges::populateRanges(const std::vector<EdgeRecord>& unfilteredContainer) {
    const auto isDropped = [&](size_t entry) {
        return _tombstones.contains(unfilteredContainer[entry]._edgeID);
    };

    _numRemainingEntities += appendKeptRanges(unfilteredContainer.size(), isDropped, _nonDeletedRanges);
}

template <TypedInternalID IDT>
void TombstoneRanges::populateRanges(const std::vector<EntityID>& unfilteredContainer) {
    const auto isDropped = [&](size_t entry) {
        return _tombstones.contains(static_cast<IDT>(unfilteredContainer[entry].getValue()));
    };

    _numRemainingEntities += appendKeptRanges(unfilteredContainer.size(), isDropped, _nonDeletedRanges);
}

template <TypedInternalID IDT>
void TombstoneRanges::populateRanges(const std::vector<EntityID>& unfilteredContainer, const std::unordered_set<EntityID>& rewritten) {
    if (rewritten.empty()) {
        populateRanges<IDT>(unfilteredContainer);
        return;
    }

    const auto isDropped = [&](size_t entry) {
        const EntityID entity = unfilteredContainer[entry];

        return _tombstones.contains(static_cast<IDT>(entity.getValue())) || rewritten.contains(entity);
    };

    _numRemainingEntities += appendKeptRanges(unfilteredContainer.size(), isDropped, _nonDeletedRanges);
}

namespace db {
template void TombstoneRanges::populateRanges<NodeID>(const std::vector<EntityID>&);
template void TombstoneRanges::populateRanges<EdgeID>(const std::vector<EntityID>&);
template void TombstoneRanges::populateRanges<NodeID>(const std::vector<EntityID>&, const std::unordered_set<EntityID>&);
template void TombstoneRanges::populateRanges<EdgeID>(const std::vector<EntityID>&, const std::unordered_set<EntityID>&);
}
