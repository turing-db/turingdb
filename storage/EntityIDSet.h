#pragma once

#include <stddef.h>
#include <stdint.h>

#include <span>
#include <vector>

#include "Bitmask.h"
#include "ID.h"
#include "buffers/ChunkVector.h"

namespace db {

// A set of node or edge IDs: a bitmap over the IDs below its size, and a hash table for the IDs
// past it. The bitmap may cover the first 2^26 IDs (8 MiB). Past them, as DuckDB sizes a join's
// perfect-hash bitmap, it takes at most one 64-bit word per ID the set has taken in since it was
// made, rounded down to a power of two, and at most 64 MiB.
class EntityIDSet {
public:
    static constexpr uint64_t MIN_BITMAP_IDS = 4096;
    static constexpr uint64_t MIN_BITMAP_BUDGET = uint64_t {1} << 26;
    static constexpr uint64_t MAX_BITMAP_IDS = uint64_t {1} << 29;

    EntityIDSet();
    ~EntityIDSet();

    // Whether @param id was not in the set; it is from now on
    bool insert(uint64_t id);

    // Insert the IDs of rows firstRow, firstRow + 1... and append to @param newRows the rows
    // whose ID was not in the set, in order
    void insertRows(std::span<const NodeID> ids, size_t firstRow, ChunkVector<size_t>& newRows);
    void insertRows(std::span<const EdgeID> ids, size_t firstRow, ChunkVector<size_t>& newRows);

    bool contains(uint64_t id) const;

    size_t getBitmapSize() const { return _bitmap.size(); }

    // Forget every ID, at the cost of the words they set rather than of the bitmap
    void clear();

private:
    DynamicLargeBitMask<uint64_t> _bitmap;
    std::vector<size_t> _setWords;
    uint64_t _insertedCount {0};

    std::vector<uint64_t> _spilledIDs;
    std::vector<uint32_t> _spilledStamps;
    uint32_t _generation {1};
    size_t _spilledCount {0};
    uint64_t _maxSpilledID {0};

    template <typename IDType>
    void insertRowsOf(std::span<const IDType> ids, size_t firstRow, ChunkVector<size_t>& newRows);

    bool insertInBitmap(uint64_t id);
    bool insertPastBitmap(uint64_t id);
    void growBitmap(uint64_t size);
    void moveSpilledIntoBitmap();
    bool insertSpilled(uint64_t id);
    bool containsSpilled(uint64_t id) const;
    void growSpilled();
    void forgetSpilled();
};

}
