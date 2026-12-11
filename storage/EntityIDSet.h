#pragma once

#include <stddef.h>
#include <stdint.h>

#include <span>
#include <vector>

#include "Bitmask.h"
#include "ID.h"

namespace db {

// A set of node or edge IDs. Both are dense from 0, so the set is a bitmap over them, grown to
// the largest ID it holds: a perfect hash, as DuckDB keys a small key range. An ID at or past
// MAX_BITMAP_IDS goes to a hash table beside it, so the bitmap never takes more than 128 MB.
class EntityIDSet {
public:
    static constexpr uint64_t MAX_BITMAP_IDS = uint64_t {1} << 30;

    EntityIDSet();
    ~EntityIDSet();

    // Whether @param id was not in the set; it is from now on
    bool insert(uint64_t id);

    // Insert the IDs of rows firstRow, firstRow + 1... and append to @param newRows the rows
    // whose ID was not in the set, in order
    void insertRows(std::span<const NodeID> ids, size_t firstRow, std::vector<size_t>& newRows);
    void insertRows(std::span<const EdgeID> ids, size_t firstRow, std::vector<size_t>& newRows);

    bool contains(uint64_t id) const;

    // Forget every ID, at the cost of the words they set rather than of the bitmap
    void clear();

private:
    DynamicLargeBitMask<uint64_t> _bitmap;
    std::vector<size_t> _setWords;

    std::vector<uint64_t> _spilledIDs;
    std::vector<uint32_t> _spilledStamps;
    uint32_t _generation {1};
    size_t _spilledCount {0};

    template <typename IDType>
    void insertRowsOf(std::span<const IDType> ids, size_t firstRow, std::vector<size_t>& newRows);

    bool insertInBitmap(uint64_t id);
    bool insertPastBitmap(uint64_t id);
    void growBitmap(uint64_t id);
    bool insertSpilled(uint64_t id);
    bool containsSpilled(uint64_t id) const;
    void growSpilled();
};

}
