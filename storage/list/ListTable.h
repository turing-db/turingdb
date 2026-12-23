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

class ListTable;

// A list named by handle: a flat list, its elements where they are, or the join of the lists
// two handles name, the left one's elements then the right one's. A flat slot names no part.
struct ListSlot {
    const CellView* _elements {nullptr};
    uint64_t _size {0};
    uint64_t _left {0};
    uint64_t _right {0};
};

static_assert(sizeof(ListSlot) == 32);

// A slot an op wrote for one step, with the table a buffer keeping it owns it into and, once
// one has this step, the handle of the table's copy
struct ListStepSlot {
    ListSlot _slot;
    ListTable* _table {nullptr};
    uint64_t _owned {0};
};

// The slots one op writes for one step: their addresses do not move until clear(). Under
// ASan clear() frees them, so a handle read past its step is reported.
class ListStepSlots {
public:
    ListStepSlots();
    ~ListStepSlots();

    ListStepSlots(const ListStepSlots&) = delete;
    ListStepSlots& operator=(const ListStepSlots&) = delete;

    // The handle of a slot naming @param list where it is
    uint64_t flat(ListView list, ListTable* table);

    // The handle of a slot joining the lists @param left and @param right name
    uint64_t join(uint64_t left, uint64_t right, ListTable* table);

    void clear();

private:
    static constexpr size_t CHUNK_SLOT_COUNT = 4096;

    std::vector<std::unique_ptr<ListStepSlot[]>> _chunks;
    size_t _chunkIndex {0};
    size_t _usedInChunk {0};

    ListStepSlot* nextSlot();
};

// The lists a program keeps for a whole run, named by handle. A buffer that keeps a list past
// its step owns its handle here: a slot of a step is copied in, its parts owned first, and a
// flat one's cells and bytes copied as a list container copies them. A handle is the address
// of a slot of the table or of a step, its low bit set for a step's, and 0 is no list.
class ListTable {
public:
    ListTable();
    ~ListTable();

    ListTable(const ListTable&) = delete;
    ListTable& operator=(const ListTable&) = delete;

    static uint64_t handleOf(const ListSlot* slot);
    static uint64_t handleOf(const ListStepSlot* slot);

    static size_t getSize(uint64_t handle);

    // The list @param handle names: a flat slot's own view, a join laid out into @param layouts
    static ListView layOut(uint64_t handle, ListBuffer<>& layouts, std::vector<uint64_t>& pending);

    // The handle of the table slot standing for @param handle, a slot of this table or of a
    // step; a step slot owned twice in one step is copied once
    uint64_t own(uint64_t handle);

    // own() on the table a step slot names, or the handle itself where it is a table's
    static uint64_t ownHandle(uint64_t handle);

    size_t getSlotCount() const { return _slotCount; }
    size_t getCopiedCellCount() const { return _copiedCellCount; }

    void clear();

private:
    static constexpr uint64_t STEP_BIT = 1;

    ListContainer _lists;
    RawBuffer<ListSlot> _slots;
    std::vector<uint64_t> _pending;
    size_t _slotCount {0};
    size_t _copiedCellCount {0};

    static bool namesAStepSlot(uint64_t handle);
    static const ListSlot& slotOf(uint64_t handle);
    static ListStepSlot& stepSlotOf(uint64_t handle);

    // The table's handle for @param handle: itself where it is the table's, the copy a step
    // slot has this step, or 0 where it has none yet
    static uint64_t ownedHandleOf(uint64_t handle);

    uint64_t appendSlot(const ListSlot& slot);
};

}
