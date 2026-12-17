#include "ListTable.h"

#include "ListWriteCursor.h"

using namespace db;

ListStepSlots::ListStepSlots()
{
}

ListStepSlots::~ListStepSlots() {
}

uint64_t ListStepSlots::flat(ListView list, ListTable* table) {
    ListStepSlot* const slot = nextSlot();
    *slot = ListStepSlot {
        ._slot = ListSlot {._elements = list.elements().data(), ._size = list.size()},
        ._table = table,
    };

    return ListTable::handleOf(slot);
}

uint64_t ListStepSlots::join(uint64_t left, uint64_t right, ListTable* table) {
    ListStepSlot* const slot = nextSlot();
    *slot = ListStepSlot {
        ._slot = ListSlot {
            ._size = ListTable::getSize(left) + ListTable::getSize(right),
            ._left = left,
            ._right = right,
        },
        ._table = table,
    };

    return ListTable::handleOf(slot);
}

void ListStepSlots::clear() {
    if constexpr (!BUFFERS_KEEP_CHUNKS) {
        _chunks.clear();
    }

    _chunkIndex = 0;
    _usedInChunk = 0;
}

ListStepSlot* ListStepSlots::nextSlot() {
    if (_chunkIndex == _chunks.size()) {
        _chunks.push_back(std::make_unique<ListStepSlot[]>(CHUNK_SLOT_COUNT));
    }

    ListStepSlot* const slot = &_chunks[_chunkIndex][_usedInChunk];
    _usedInChunk++;

    if (_usedInChunk == CHUNK_SLOT_COUNT) {
        _chunkIndex++;
        _usedInChunk = 0;
    }

    return slot;
}

ListTable::ListTable()
{
}

ListTable::~ListTable() {
}

uint64_t ListTable::handleOf(const ListSlot* slot) {
    return reinterpret_cast<uintptr_t>(slot);
}

uint64_t ListTable::handleOf(const ListStepSlot* slot) {
    return reinterpret_cast<uintptr_t>(slot) | STEP_BIT;
}

size_t ListTable::getSize(uint64_t handle) {
    return slotOf(handle)._size;
}

ListView ListTable::layOut(uint64_t handle, ListBuffer<>& layouts, std::vector<uint64_t>& pending) {
    const ListSlot& slot = slotOf(handle);
    if (slot._left == 0) {
        return ListView {slot._elements, slot._size};
    }

    ListWriteCursor cursor = layouts.reserveViews(slot._size);

    pending.clear();
    pending.push_back(slot._right);
    pending.push_back(slot._left);

    while (!pending.empty()) {
        const ListSlot& part = slotOf(pending.back());
        pending.pop_back();

        if (part._left != 0) {
            pending.push_back(part._right);
            pending.push_back(part._left);
        } else {
            for (size_t index = 0; index < part._size; index++) {
                cursor.writeView(part._elements[index]);
            }
        }
    }

    return cursor.getView();
}

uint64_t ListTable::own(uint64_t handle) {
    if (const uint64_t owned = ownedHandleOf(handle)) {
        return owned;
    }

    _pending.clear();
    _pending.push_back(handle);

    while (!_pending.empty()) {
        ListStepSlot& step = stepSlotOf(_pending.back());
        const ListSlot& slot = step._slot;

        if (step._owned != 0) {
            _pending.pop_back();
        } else if (slot._left == 0) {
            const ListView copied = _lists.copy(ListView {slot._elements, slot._size});
            _copiedCellCount += slot._size;

            step._owned = appendSlot(ListSlot {._elements = copied.elements().data(), ._size = copied.size()});
            _pending.pop_back();
        } else {
            const uint64_t left = ownedHandleOf(slot._left);
            const uint64_t right = ownedHandleOf(slot._right);

            if (left == 0) {
                _pending.push_back(slot._left);
            } else if (right == 0) {
                _pending.push_back(slot._right);
            } else {
                step._owned = appendSlot(ListSlot {._size = slot._size, ._left = left, ._right = right});
                _pending.pop_back();
            }
        }
    }

    return ownedHandleOf(handle);
}

uint64_t ListTable::ownHandle(uint64_t handle) {
    if (!namesAStepSlot(handle)) {
        return handle;
    }

    return stepSlotOf(handle)._table->own(handle);
}

void ListTable::clear() {
    _lists.clear();
    _slots.clear();
    _slotCount = 0;
    _copiedCellCount = 0;
}

bool ListTable::namesAStepSlot(uint64_t handle) {
    return (handle & STEP_BIT) != 0;
}

const ListSlot& ListTable::slotOf(uint64_t handle) {
    return *reinterpret_cast<const ListSlot*>(handle & ~STEP_BIT);
}

ListStepSlot& ListTable::stepSlotOf(uint64_t handle) {
    return *reinterpret_cast<ListStepSlot*>(handle & ~STEP_BIT);
}

uint64_t ListTable::ownedHandleOf(uint64_t handle) {
    if (!namesAStepSlot(handle)) {
        return handle;
    }

    return stepSlotOf(handle)._owned;
}

uint64_t ListTable::appendSlot(const ListSlot& slot) {
    _slots.reserveContiguous(1);
    ListSlot* const kept = _slots.nextPtr();
    *kept = slot;
    _slots.commit(1);
    _slotCount++;

    return handleOf(kept);
}
