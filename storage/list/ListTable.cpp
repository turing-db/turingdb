#include "ListTable.h"

#include "ListWriteCursor.h"

using namespace db;

namespace {

// Where own() copies into the run table: the table's own members
struct RunTableDestination {
    const ListSlotLifetime& _lifetime;
    RawBuffer<ListSlot>& _slots;
    ListContainer& _cells;
    size_t& _slotCount;
    size_t& _copiedCellCount;

    const ListSlotLifetime& getLifetime() const { return _lifetime; }

    uint64_t appendSlot(const ListSlot& slot) {
        _slots.reserveContiguous(1);
        ListSlot* const kept = _slots.nextPtr();
        *kept = slot;
        _slots.commit(1);
        _slotCount++;

        return ListTable::handleOf(kept);
    }

    ListView copyCells(ListView list) {
        _copiedCellCount += list.size();

        return _cells.copy(list);
    }
};

// Where own() copies into a storage: the storage's own members
struct StorageDestination {
    ListSlotStorage* _storage {nullptr};
    const ListSlotLifetime& _lifetime;
    RawBuffer<ListTransientSlot>& _slots;
    std::unique_ptr<ListContainer>& _cells;
    size_t& _slotCount;
    size_t& _copiedCellCount;

    const ListSlotLifetime& getLifetime() const { return _lifetime; }

    uint64_t appendSlot(const ListSlot& slot) {
        _slots.reserveContiguous(1);
        ListTransientSlot* const kept = _slots.nextPtr();
        *kept = ListTransientSlot {._slot = slot, ._storage = _storage};
        _slots.commit(1);
        _slotCount++;

        return ListTable::handleOf(kept);
    }

    ListView copyCells(ListView list) {
        if (!_cells) {
            _cells = std::make_unique<ListContainer>();
        }

        _copiedCellCount += list.size();

        return _cells->copy(list);
    }
};

// The handle of @param destination standing for @param handle without a copy: itself where the
// slots it names live as long as the destination, the copy it forwards to where that copy still
// does, or 0 where it needs a copy
template <typename Destination>
[[gnu::always_inline]] inline uint64_t keptHandleOf(const Destination& destination, uint64_t handle) {
    if (!ListTable::namesATransientSlot(handle)) {
        return handle;
    }

    const ListTransientSlot& slot = ListTable::transientSlotOf(handle);
    const ListSlotLifetime& lifetime = destination.getLifetime();
    const ListSlotLifetime* const ownedBy = slot._ownedBy;
    const bool forwardsHere = ownedBy == &lifetime && slot._ownedEpoch == lifetime.getEpoch();
    if (forwardsHere) {
        return slot._owned;
    }

    const ListSlotLifetime& storageLifetime = slot._storage->getLifetime();
    if (&storageLifetime == &lifetime || storageLifetime.outlives(lifetime)) {
        return handle;
    }

    const bool forwardHolds = ownedBy && ownedBy->getEpoch() == slot._ownedEpoch && ownedBy->outlives(lifetime);

    return forwardHolds ? slot._owned : 0;
}

template <typename Destination>
[[gnu::always_inline]] inline void forwardTo(Destination& destination, ListTransientSlot& slot, uint64_t owned) {
    const ListSlotLifetime& lifetime = destination.getLifetime();

    slot._owned = owned;
    slot._ownedBy = &lifetime;
    slot._ownedEpoch = lifetime.getEpoch();
}

template <typename Destination>
[[gnu::always_inline]] inline uint64_t copyFlat(Destination& destination, ListTransientSlot& transient) {
    const ListView elements = ListTable::flatView(transient._slot);
    const bool keepsElements = transient._storage->getElementsLifetime().outlives(destination.getLifetime());
    const ListView copied = keepsElements ? elements : destination.copyCells(elements);

    const uint64_t owned = destination.appendSlot(ListSlot {._elements = copied.elements().data(), ._size = copied.size()});
    forwardTo(destination, transient, owned);

    return owned;
}

// The copy of @param transient in @param destination where none of its parts needs one first, or 0
// with @param pendingPart set to the part that does
template <typename Destination>
[[gnu::always_inline]] inline uint64_t copyWherePartsAreKept(Destination& destination, ListTransientSlot& transient, uint64_t& pendingPart) {
    const ListSlot& slot = transient._slot;
    if (slot._left == 0) {
        return copyFlat(destination, transient);
    }

    const uint64_t left = keptHandleOf(destination, slot._left);
    const uint64_t right = left == 0 ? 0 : keptHandleOf(destination, slot._right);
    if (left == 0) {
        pendingPart = slot._left;
        return 0;
    } else if (right == 0) {
        pendingPart = slot._right;
        return 0;
    }

    const uint64_t owned = destination.appendSlot(ListSlot {._size = slot._size, ._left = left, ._right = right});
    forwardTo(destination, transient, owned);

    return owned;
}

// Copies the parts of @param handle that need a copy, @param pendingPart first, then the slot
template <typename Destination>
uint64_t ownPartsInto(Destination& destination, uint64_t handle, uint64_t pendingPart, std::vector<uint64_t>& pending) {
    pending.clear();
    pending.push_back(handle);
    pending.push_back(pendingPart);

    while (!pending.empty()) {
        if (copyWherePartsAreKept(destination, ListTable::transientSlotOf(pending.back()), pendingPart) != 0) {
            pending.pop_back();
        } else {
            pending.push_back(pendingPart);
        }
    }

    return ListTable::transientSlotOf(handle)._owned;
}

// The handle of @param destination standing for @param handle where it needs no copy or only a
// copy of its own slot, or 0 with @param pendingPart set to the part that needs a copy first
template <typename Destination>
[[gnu::always_inline]] inline uint64_t ownWherePartsAreKept(Destination& destination, uint64_t handle, uint64_t& pendingPart) {
    if (const uint64_t kept = keptHandleOf(destination, handle)) {
        return kept;
    }

    return copyWherePartsAreKept(destination, ListTable::transientSlotOf(handle), pendingPart);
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

ListTable::ListTable()
{
    _lifetime.setRunLived();
}

ListTable::~ListTable() {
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

uint64_t ListTable::own(uint64_t handle) {
    RunTableDestination destination {
        ._lifetime = _lifetime,
        ._slots = _slots,
        ._cells = _lists,
        ._slotCount = _slotCount,
        ._copiedCellCount = _copiedCellCount,
    };

    uint64_t pendingPart = 0;
    if (const uint64_t owned = ownWherePartsAreKept(destination, handle, pendingPart)) {
        return owned;
    }

    return ownParts(handle, pendingPart);
}

[[gnu::noinline]] uint64_t ListTable::ownParts(uint64_t handle, uint64_t pendingPart) {
    RunTableDestination destination {
        ._lifetime = _lifetime,
        ._slots = _slots,
        ._cells = _lists,
        ._slotCount = _slotCount,
        ._copiedCellCount = _copiedCellCount,
    };

    return ownPartsInto(destination, handle, pendingPart, _pending);
}

size_t ListTable::getByteCount() const {
    return _slots.getByteCount() + _lists.getByteCount() + _pending.size() * sizeof(uint64_t);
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

uint64_t ListSlotStorage::own(uint64_t handle) {
    StorageDestination destination {
        ._storage = this,
        ._lifetime = _lifetime,
        ._slots = _slots,
        ._cells = _cells,
        ._slotCount = _slotCount,
        ._copiedCellCount = _copiedCellCount,
    };

    uint64_t pendingPart = 0;
    if (const uint64_t owned = ownWherePartsAreKept(destination, handle, pendingPart)) {
        return owned;
    }

    return ownParts(handle, pendingPart);
}

[[gnu::noinline]] uint64_t ListSlotStorage::ownParts(uint64_t handle, uint64_t pendingPart) {
    StorageDestination destination {
        ._storage = this,
        ._lifetime = _lifetime,
        ._slots = _slots,
        ._cells = _cells,
        ._slotCount = _slotCount,
        ._copiedCellCount = _copiedCellCount,
    };

    return ownPartsInto(destination, handle, pendingPart, _pending);
}

size_t ListSlotStorage::getByteCount() const {
    const size_t cellBytes = _cells ? _cells->getByteCount() : 0;

    return _slots.getByteCount() + cellBytes + _pending.size() * sizeof(uint64_t);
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

void ListSlotStorage::release() {
    clear();
    _slots.release();
    _cells.reset();
    _pending.clear();
    _pending.shrink_to_fit();
}

ListTransientSlot* ListSlotStorage::nextSlot() {
    _slots.reserveContiguous(1);
    ListTransientSlot* const slot = _slots.nextPtr();
    _slots.commit(1);
    _slotCount++;

    return slot;
}
