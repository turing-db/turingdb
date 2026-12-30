#pragma once

#include <stddef.h>
#include <stdint.h>

#include <memory>
#include <vector>

#include "ListBuffer.h"
#include "ListContainer.h"
#include "ListView.h"

#include "buffers/RawBuffer.h"

namespace db {

class ListSlotStorage;

// A list named by handle: a flat list, its elements where they are, or the join of the lists
// two handles name, the left one's elements then the right one's. A flat slot names no part.
struct ListSlot {
    const CellView* _elements {nullptr};
    uint64_t _size {0};
    uint64_t _left {0};
    uint64_t _right {0};
};

static_assert(sizeof(ListSlot) == 32);

// How long a store of list slots holds them: the [begin, end] interval of the step block it is
// emptied with, in a numbering of step blocks where a block's interval holds those of the
// blocks inside it, and how many times it was emptied. A store whose interval is not known
// outlives no other; a run-lived one outlives every other.
class ListSlotLifetime {
public:
    ListSlotLifetime();
    ~ListSlotLifetime();

    void setInterval(size_t begin, size_t end);
    void setRunLived();

    // Whether this store holds its slots at least as long as @param other does
    bool outlives(const ListSlotLifetime& other) const {
        return _runLived || (_known && other._known && _begin <= other._begin && other._end <= _end);
    }

    uint64_t getEpoch() const { return _epoch; }
    void nextEpoch() { _epoch++; }

private:
    size_t _begin {0};
    size_t _end {0};
    uint64_t _epoch {0};
    bool _known {false};
    bool _runLived {false};
};

// A slot of a store emptied with a step block, the store it is in, and the copy the store that
// last kept it made, with that store's epoch then
struct ListTransientSlot {
    ListSlot _slot;
    ListSlotStorage* _storage {nullptr};
    uint64_t _owned {0};
    const ListSlotLifetime* _ownedBy {nullptr};
    uint64_t _ownedEpoch {0};
};

static_assert(sizeof(ListTransientSlot) == 64);

// The lists a program keeps for a whole run, named by handle. A store that keeps a list past
// its step owns its handle here or in a ListSlotStorage of its own. A handle is the address of
// a slot, its low bit set for a ListTransientSlot, and 0 is no list.
class ListTable {
public:
    ListTable();
    ~ListTable();

    ListTable(const ListTable&) = delete;
    ListTable& operator=(const ListTable&) = delete;

    static uint64_t handleOf(const ListSlot* slot) { return reinterpret_cast<uintptr_t>(slot); }
    static uint64_t handleOf(const ListTransientSlot* slot) { return reinterpret_cast<uintptr_t>(slot) | TRANSIENT_BIT; }

    static bool namesATransientSlot(uint64_t handle) { return (handle & TRANSIENT_BIT) != 0; }
    static const ListSlot& slotOf(uint64_t handle) { return *reinterpret_cast<const ListSlot*>(handle & ~TRANSIENT_BIT); }
    static ListTransientSlot& transientSlotOf(uint64_t handle) { return *reinterpret_cast<ListTransientSlot*>(handle & ~TRANSIENT_BIT); }

    static size_t getSize(uint64_t handle) { return slotOf(handle)._size; }

    // The list a flat slot names, where its elements are
    static ListView flatView(const ListSlot& slot) { return ListView {slot._elements, slot._size}; }

    // The list @param handle names: a flat slot's own view, a join laid out into @param layouts
    static ListView layOut(uint64_t handle, ListBuffer<>& layouts, std::vector<uint64_t>& pending);

    // The handle of this table standing for @param handle: itself where the slots it names
    // live for the run, or a copy, its parts owned first. A flat slot's elements are copied
    // unless they live for the run already.
    uint64_t own(uint64_t handle);

    ListSlotLifetime& getLifetime() { return _lifetime; }
    const ListSlotLifetime& getLifetime() const { return _lifetime; }

    size_t getSlotCount() const { return _slotCount; }
    size_t getCopiedCellCount() const { return _copiedCellCount; }
    size_t getByteCount() const;

    void clear();

private:
    static constexpr uint64_t TRANSIENT_BIT = 1;

    ListSlotLifetime _lifetime;
    ListContainer _lists;
    RawBuffer<ListSlot> _slots;
    std::vector<uint64_t> _pending;
    size_t _slotCount {0};
    size_t _copiedCellCount {0};

    uint64_t ownParts(uint64_t handle, uint64_t pendingPart);
};

// The slots of lists named by handle that a store emptied with a step block holds: an op's
// slots for one step, or the copies a buffer keeps of the handles it holds. Their addresses do
// not move until clear(), which starts a new epoch.
class ListSlotStorage {
public:
    ListSlotStorage();
    ~ListSlotStorage();

    ListSlotStorage(const ListSlotStorage&) = delete;
    ListSlotStorage& operator=(const ListSlotStorage&) = delete;

    // The handle of a slot naming @param list where it is
    uint64_t flat(ListView list);

    // The handle of a slot joining the lists @param left and @param right name
    uint64_t join(uint64_t left, uint64_t right);

    // The handle of this storage standing for @param handle: itself where the slots it names
    // live as long as this storage, or a copy, its parts owned first. A flat slot's elements
    // are copied unless they live as long already.
    uint64_t own(uint64_t handle);

    ListSlotLifetime& getLifetime() { return _lifetime; }
    const ListSlotLifetime& getLifetime() const { return _lifetime; }

    // How long the elements of its flat slots live: the lists an op names, or a store's own
    // lifetime for the copies it holds
    ListSlotLifetime& getElementsLifetime() { return _elementsLifetime; }
    const ListSlotLifetime& getElementsLifetime() const { return _elementsLifetime; }

    size_t getSlotCount() const { return _slotCount; }
    size_t getCopiedCellCount() const { return _copiedCellCount; }

    // The bytes of the slots and of the cells copied into the storage
    size_t getByteCount() const;

    void clear();

    // Empty the storage as clear() does, then free everything it holds
    void release();

    bool holdsChunks() const { return _slots.holdsChunks(); }

    size_t getPendingCapacity() const { return _pending.capacity(); }

private:
    ListSlotLifetime _lifetime;
    ListSlotLifetime _elementsLifetime;
    RawBuffer<ListTransientSlot> _slots;
    std::unique_ptr<ListContainer> _cells;
    std::vector<uint64_t> _pending;
    size_t _slotCount {0};
    size_t _copiedCellCount {0};

    ListTransientSlot* nextSlot();
    uint64_t ownParts(uint64_t handle, uint64_t pendingPart);
};

}
