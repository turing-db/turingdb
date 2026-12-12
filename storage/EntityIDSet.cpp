#include "EntityIDSet.h"

#include <algorithm>
#include <bit>

using namespace db;

namespace {

constexpr size_t BITS_PER_WORD = 64;

constexpr size_t INITIAL_SPILLED_SLOTS = 1024;

uint64_t scatter(uint64_t key) {
    return (key * 0x9E3779B97F4A7C15ull) >> 32;
}

}

EntityIDSet::EntityIDSet()
    : _bitmap(0)
{
}

EntityIDSet::~EntityIDSet() {
}

[[gnu::always_inline]] inline bool EntityIDSet::insertInBitmap(uint64_t id) {
    const size_t wordIndex = id / BITS_PER_WORD;
    const uint64_t bit = uint64_t {1} << (id % BITS_PER_WORD);
    uint64_t& word = _bitmap.data()[wordIndex];

    if ((word & bit) != 0) {
        return false;
    }

    if (word == 0) {
        _setWords.push_back(wordIndex);
    }

    word |= bit;

    return true;
}

bool EntityIDSet::insertPastBitmap(uint64_t id) {
    const uint64_t budget = std::clamp(std::bit_floor((_insertedCount + 1) * BITS_PER_WORD), MIN_BITMAP_BUDGET, MAX_BITMAP_IDS);

    if (id >= budget) {
        return insertSpilled(id);
    }

    const uint64_t doubled = std::max(2 * static_cast<uint64_t>(_bitmap.size()), MIN_BITMAP_IDS);
    const uint64_t spilledBound = _spilledCount == 0 ? 0 : std::min(_maxSpilledID, budget - 1) + 1;
    growBitmap(std::min(std::max({id + 1, spilledBound, doubled}), budget));

    return insertInBitmap(id);
}

bool EntityIDSet::insert(uint64_t id) {
    const bool inserted = id < _bitmap.size() ? insertInBitmap(id) : insertPastBitmap(id);

    if (inserted) {
        _insertedCount++;
    }

    return inserted;
}

void EntityIDSet::insertRows(std::span<const NodeID> ids, size_t firstRow, std::vector<size_t>& newRows) {
    insertRowsOf(ids, firstRow, newRows);
}

void EntityIDSet::insertRows(std::span<const EdgeID> ids, size_t firstRow, std::vector<size_t>& newRows) {
    insertRowsOf(ids, firstRow, newRows);
}

template <typename IDType>
void EntityIDSet::insertRowsOf(std::span<const IDType> ids, size_t firstRow, std::vector<size_t>& newRows) {
    const size_t idCount = ids.size();

    for (size_t index = 0; index < idCount; index++) {
        const uint64_t id = ids[index].getValue();
        const bool inserted = id < _bitmap.size() ? insertInBitmap(id) : insertPastBitmap(id);

        if (inserted) {
            _insertedCount++;
            newRows.push_back(firstRow + index);
        }
    }
}

bool EntityIDSet::contains(uint64_t id) const {
    return id < _bitmap.size() ? _bitmap.test(id) : containsSpilled(id);
}

void EntityIDSet::clear() {
    uint64_t* words = _bitmap.data();
    for (const size_t wordIndex : _setWords) {
        words[wordIndex] = 0;
    }

    _setWords.clear();

    forgetSpilled();
}

void EntityIDSet::growBitmap(uint64_t size) {
    const uint64_t wordAligned = (size + BITS_PER_WORD - 1) / BITS_PER_WORD * BITS_PER_WORD;

    _bitmap.resize(wordAligned);

    if (_spilledCount != 0) {
        moveSpilledIntoBitmap();
    }
}

void EntityIDSet::moveSpilledIntoBitmap() {
    const std::vector<uint64_t> ids(_spilledIDs);
    const std::vector<uint32_t> stamps(_spilledStamps);
    const uint32_t generation = _generation;
    const size_t bitmapSize = _bitmap.size();

    forgetSpilled();

    for (size_t slot = 0; slot < ids.size(); slot++) {
        const uint64_t id = ids[slot];

        if (stamps[slot] != generation) {
            continue;
        } else if (id < bitmapSize) {
            insertInBitmap(id);
        } else {
            insertSpilled(id);
        }
    }
}

// An open-addressing table emptied in constant time: a slot counts only while its stamp is
// the generation, which a clear bumps
bool EntityIDSet::insertSpilled(uint64_t id) {
    if ((_spilledCount + 1) * 2 >= _spilledIDs.size()) {
        growSpilled();
    }

    const size_t mask = _spilledIDs.size() - 1;
    size_t slot = scatter(id) & mask;

    while (_spilledStamps[slot] == _generation) {
        if (_spilledIDs[slot] == id) {
            return false;
        }

        slot = (slot + 1) & mask;
    }

    _spilledIDs[slot] = id;
    _spilledStamps[slot] = _generation;
    _spilledCount++;
    _maxSpilledID = std::max(_maxSpilledID, id);

    return true;
}

bool EntityIDSet::containsSpilled(uint64_t id) const {
    if (_spilledIDs.empty()) {
        return false;
    }

    const size_t mask = _spilledIDs.size() - 1;
    size_t slot = scatter(id) & mask;

    while (_spilledStamps[slot] == _generation) {
        if (_spilledIDs[slot] == id) {
            return true;
        }

        slot = (slot + 1) & mask;
    }

    return false;
}

void EntityIDSet::growSpilled() {
    const size_t slotCount = _spilledIDs.empty() ? INITIAL_SPILLED_SLOTS : _spilledIDs.size() * 2;
    const std::vector<uint64_t> ids(_spilledIDs);
    const std::vector<uint32_t> stamps(_spilledStamps);

    _spilledIDs.assign(slotCount, 0);
    _spilledStamps.assign(slotCount, 0);

    const size_t carried = _spilledCount;
    _spilledCount = 0;

    for (size_t slot = 0; slot < ids.size() && _spilledCount < carried; slot++) {
        if (stamps[slot] == _generation) {
            insertSpilled(ids[slot]);
        }
    }
}

void EntityIDSet::forgetSpilled() {
    _spilledCount = 0;
    _maxSpilledID = 0;
    _generation++;

    if (_generation == 0) {
        std::fill(_spilledStamps.begin(), _spilledStamps.end(), 0);
        _generation = 1;
    }
}
