#include "ListTable.h"

#include "ListWriteCursor.h"

using namespace db;

namespace {

// The handle of @param destination standing for @param handle without a copy: itself where the
// slots it names live as long as the destination, the copy it forwards to where that copy still
// does, or 0 where it needs a copy
template <typename Destination>
uint64_t keptHandleOf(const Destination& destination, uint64_t handle) {
    if (!ListTable::namesATransientSlot(handle)) {
        return handle;
    }

    const ListTransientSlot& slot = ListTable::transientSlotOf(handle);
    const ListSlotLifetime& lifetime = destination.getLifetime();
    const ListSlotLifetime& storageLifetime = slot._storage->getLifetime();
    if (&storageLifetime == &lifetime || storageLifetime.outlives(lifetime)) {
        return handle;
    }

    const ListSlotLifetime* const ownedBy = slot._ownedBy;
    const bool forwardHolds = ownedBy
                           && ownedBy->getEpoch() == slot._ownedEpoch
                           && (ownedBy == &lifetime || ownedBy->outlives(lifetime));

    return forwardHolds ? slot._owned : 0;
}

template <typename Destination>
void forwardTo(Destination& destination, ListTransientSlot& slot, uint64_t owned) {
    const ListSlotLifetime& lifetime = destination.getLifetime();

    slot._owned = owned;
    slot._ownedBy = &lifetime;
    slot._ownedEpoch = lifetime.getEpoch();
}

// Copies the slots @param handle names that do not live as long as @param destination into it,
// a join's parts before the join, and returns the handle standing for it there
template <typename Destination>
uint64_t ownInto(Destination& destination, uint64_t handle, bool shallow, std::vector<uint64_t>& pending) {
    if (const uint64_t kept = keptHandleOf(destination, handle)) {
        return kept;
    }

    pending.clear();
    pending.push_back(handle);

    while (!pending.empty()) {
        const uint64_t next = pending.back();
        ListTransientSlot& transient = ListTable::transientSlotOf(next);
        const ListSlot& slot = transient._slot;

        if (keptHandleOf(destination, next) != 0) {
            pending.pop_back();
        } else if (slot._left == 0) {
            const ListView elements = ListTable::flatView(slot);
            const ListView copied = shallow ? elements : destination.copyCells(elements);

            forwardTo(destination, transient, destination.appendSlot(ListSlot {._elements = copied.elements().data(), ._size = copied.size()}));
            pending.pop_back();
        } else {
            const uint64_t left = keptHandleOf(destination, slot._left);
            const uint64_t right = keptHandleOf(destination, slot._right);

            if (left == 0) {
                pending.push_back(slot._left);
            } else if (right == 0) {
                pending.push_back(slot._right);
            } else {
                forwardTo(destination, transient, destination.appendSlot(ListSlot {._size = slot._size, ._left = left, ._right = right}));
                pending.pop_back();
            }
        }
    }

    return keptHandleOf(destination, handle);
}

}

ListSlotLifetime::ListSlotLifetime()
{
}

ListSlotLifetime::~ListSlotLifetime() {
}

void ListSlotLifetime::setInterval(size_t begin, size_t end) {
    _begin = begin;
    _end = end;
    _known = true;
}

void ListSlotLifetime::setRunLived() {
    _runLived = true;
}

bool ListSlotLifetime::outlives(const ListSlotLifetime& other) const {
    if (_runLived) {
        return true;
    } else if (!_known || !other._known) {
        return false;
    }

    return _begin <= other._begin && other._end <= _end;
}

ListTable::ListTable()
{
    _lifetime.setRunLived();
}

ListTable::~ListTable() {
}

uint64_t ListTable::handleOf(const ListSlot* slot) {
    return reinterpret_cast<uintptr_t>(slot);
}

uint64_t ListTable::handleOf(const ListTransientSlot* slot) {
    return reinterpret_cast<uintptr_t>(slot) | TRANSIENT_BIT;
}

bool ListTable::namesATransientSlot(uint64_t handle) {
    return (handle & TRANSIENT_BIT) != 0;
}

const ListSlot& ListTable::slotOf(uint64_t handle) {
    return *reinterpret_cast<const ListSlot*>(handle & ~TRANSIENT_BIT);
}

ListTransientSlot& ListTable::transientSlotOf(uint64_t handle) {
    return *reinterpret_cast<ListTransientSlot*>(handle & ~TRANSIENT_BIT);
}

size_t ListTable::getSize(uint64_t handle) {
    return slotOf(handle)._size;
}

ListView ListTable::flatView(const ListSlot& slot) {
    return ListView {slot._elements, slot._size};
}

ListView ListTable::layOut(uint64_t handle, ListBuffer<>& layouts, std::vector<uint64_t>& pending) {
    const ListSlot& slot = slotOf(handle);
    if (slot._left == 0) {
        return flatView(slot);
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

uint64_t ListTable::own(uint64_t handle, bool shallow) {
    return ownInto(*this, handle, shallow, _pending);
}

uint64_t ListTable::ownHandle(uint64_t handle) {
    if (!namesATransientSlot(handle)) {
        return handle;
    }

    return transientSlotOf(handle)._storage->getRunTable()->own(handle, false);
}

uint64_t ListTable::appendSlot(const ListSlot& slot) {
    _slots.reserveContiguous(1);
    ListSlot* const kept = _slots.nextPtr();
    *kept = slot;
    _slots.commit(1);
    _slotCount++;

    return handleOf(kept);
}

ListView ListTable::copyCells(ListView list) {
    _copiedCellCount += list.size();

    return _lists.copy(list);
}

void ListTable::clear() {
    _lists.clear();
    _slots.clear();
    _slotCount = 0;
    _copiedCellCount = 0;
    _lifetime.nextEpoch();
}

ListSlotStorage::ListSlotStorage()
{
}

ListSlotStorage::~ListSlotStorage() {
}

uint64_t ListSlotStorage::flat(ListView list) {
    ListTransientSlot* const slot = nextSlot();
    *slot = ListTransientSlot {
        ._slot = ListSlot {._elements = list.elements().data(), ._size = list.size()},
        ._storage = this,
    };

    return ListTable::handleOf(slot);
}

uint64_t ListSlotStorage::join(uint64_t left, uint64_t right) {
    ListTransientSlot* const slot = nextSlot();
    *slot = ListTransientSlot {
        ._slot = ListSlot {
            ._size = ListTable::getSize(left) + ListTable::getSize(right),
            ._left = left,
            ._right = right,
        },
        ._storage = this,
    };

    return ListTable::handleOf(slot);
}

uint64_t ListSlotStorage::own(uint64_t handle, bool shallow) {
    return ownInto(*this, handle, shallow, _pending);
}

uint64_t ListSlotStorage::appendSlot(const ListSlot& slot) {
    ListTransientSlot* const kept = nextSlot();
    *kept = ListTransientSlot {._slot = slot, ._storage = this};

    return ListTable::handleOf(kept);
}

ListView ListSlotStorage::copyCells(ListView list) {
    if (!_cells) {
        _cells = std::make_unique<ListContainer>();
    }

    _copiedCellCount += list.size();

    return _cells->copy(list);
}

void ListSlotStorage::clear() {
    _slots.clear();
    _slotCount = 0;
    _copiedCellCount = 0;
    _lifetime.nextEpoch();

    if (_cells) {
        _cells->clear();
    }
}

ListTransientSlot* ListSlotStorage::nextSlot() {
    _slots.reserveContiguous(1);
    ListTransientSlot* const slot = _slots.nextPtr();
    _slots.commit(1);
    _slotCount++;

    return slot;
}
