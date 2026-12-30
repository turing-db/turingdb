#include "NLGroupHashTable.h"

#include <string.h>

#include <algorithm>
#include <bit>
#include <concepts>
#include <functional>

#include "columns/ColumnOptVector.h"

#include "NLValueStore.h"

#include "BioAssert.h"
#include "Hash.h"
#include "Overloaded.h"

using namespace db;

namespace {

constexpr size_t INITIAL_CELL_COUNT = 256;

constexpr size_t ASSIGN_BATCH_ROWS = 256;

// Past this size most lookups miss the cache, so a lookup prefetches the cell of the row
// PREFETCH_DISTANCE rows further on
constexpr size_t PREFETCH_TABLE_BYTES = 1 << 20;
constexpr size_t PREFETCH_DISTANCE = 16;

constexpr size_t NARROW_GROUP_INDEX_BYTES = 6;
static_assert(std::endian::native == std::endian::little, "A narrow group index is the low bytes of its size_t");
static_assert(NLByteKeyCells::NO_VALUE == NLGroupAssignment::NO_GROUP);

template <size_t Words>
uint64_t hashPackedKey(const NLPackedKey<Words>& key) {
    uint64_t hash = mixKeyBits(key._words[0]);

    for (size_t word = 1; word < Words; word++) {
        hash = mixKeyBits(hash ^ key._words[word]);
    }

    return hash;
}

template <size_t Width>
void packRowGroupColumn(const Column* column, size_t beginRow, size_t endRow, const NLKeyPackTarget& target) {
    const ChunkVector<size_t>& raw = static_cast<const ColumnVector<size_t>*>(column)->getRaw();
    std::byte* value = target._values;

    for (size_t row = beginRow; row < endRow; row++) {
        memcpy(value, &raw[row], Width);
        value += target._valueStride;
    }
}

void appendRowGroupKey(const Column* column, size_t row, NLSerializedKey& key) {
    const ChunkVector<size_t>& raw = static_cast<const ColumnVector<size_t>*>(column)->getRaw();
    key.append(reinterpret_cast<const char*>(&raw[row]), sizeof(size_t));
}

// Re-place every filled cell of a table, which is kept at most half full, into one twice its size
template <typename Cells, typename CellHash>
void growCells(Cells& cells, CellHash cellHash) {
    using Cell = typename Cells::value_type;

    Cells grown(cells.size() * 2);
    const size_t mask = grown.size() - 1;

    for (const Cell& cell : cells) {
        if (cell.isEmpty()) {
            continue;
        }

        size_t slot = cellHash(cell) & mask;
        while (!grown[slot].isEmpty()) {
            slot = (slot + 1) & mask;
        }

        grown[slot] = cell;
    }

    cells.swap(grown);
}

}

NLGroupAssignment::NLGroupAssignment(std::span<size_t> groups, ChunkVector<size_t>& newGroupRows, size_t& groupCount, bool createsGroups)
    : _groups(groups),
    _newGroupRows(newGroupRows),
    _groupCount(groupCount),
    _createsGroups(createsGroups)
{
}

NLGroupAssignment::~NLGroupAssignment() {
}

size_t NLGroupAssignment::createGroup(size_t row) {
    if (!_createsGroups) {
        return NO_GROUP;
    }

    _newGroupRows.push_back(row);

    return _groupCount++;
}

void NLGroupAssignment::assignNullGroup(size_t row, size_t* nullGroup) {
    if (*nullGroup == NO_GROUP) {
        *nullGroup = createGroup(row);
    }

    setGroup(row, *nullGroup);
}

void NLKeylessGroupHashTable::assign(std::span<const Column* const> keyColumns, NLGroupAssignment& assignment) {
    const size_t rowCount = assignment.getRowCount();

    for (size_t row = 0; row < rowCount; row++) {
        assignment.setGroup(row, 0);
    }
}

void NLKeylessGroupHashTable::clear() {
}

void NLKeylessGroupHashTable::release() {
}

template <typename Key, bool NullAside>
NLPackedKeyBatch<Key, NullAside>::NLPackedKeyBatch() {
}

template <typename Key, bool NullAside>
NLPackedKeyBatch<Key, NullAside>::~NLPackedKeyBatch() {
}

template <typename Key, bool NullAside>
void NLPackedKeyBatch<Key, NullAside>::pack(std::span<const Column* const> keyColumns, size_t beginRow, size_t endRow) {
    const size_t batchRows = endRow - beginRow;

    _keys.assign(batchRows, Key {});

    std::byte* keyBytes = reinterpret_cast<std::byte*>(_keys.data());

    NLKeyPackTarget target;
    target._valueStride = sizeof(Key);

    if constexpr (NullAside) {
        _nulls.assign(batchRows, std::byte {0});
        target._nulls = _nulls.data();
        target._nullStride = 1;
    } else {
        target._nulls = keyBytes;
        target._nullStride = sizeof(Key);
    }

    for (size_t keyIndex = 0; keyIndex < _keyColumns.size(); keyIndex++) {
        const NLPackedKeyColumn& column = _keyColumns[keyIndex];

        target._values = keyBytes + column._valueOffset;
        target._nullBit = column._nullBit;

        column._pack(keyColumns[keyIndex], beginRow, endRow, target);
    }
}

template <typename Key, bool NullAside>
NLDirectGroupHashTable<Key, NullAside>::NLDirectGroupHashTable() {
}

template <typename Key, bool NullAside>
NLDirectGroupHashTable<Key, NullAside>::~NLDirectGroupHashTable() {
}

template <typename Key, bool NullAside>
NLGroupHashTableKind NLDirectGroupHashTable<Key, NullAside>::getKind() const {
    if constexpr (std::same_as<Key, uint8_t> && NullAside) {
        return NLGroupHashTableKind::NullableDirect8;
    } else if constexpr (std::same_as<Key, uint8_t>) {
        return NLGroupHashTableKind::Direct8;
    } else if constexpr (NullAside) {
        return NLGroupHashTableKind::NullableDirect16;
    } else {
        return NLGroupHashTableKind::Direct16;
    }
}

template <typename Key, bool NullAside>
void NLDirectGroupHashTable<Key, NullAside>::assign(std::span<const Column* const> keyColumns,
                                                    NLGroupAssignment& assignment) {
    const size_t rowCount = assignment.getRowCount();

    if (_groups.empty()) {
        _groups.assign(std::numeric_limits<Key>::max() + size_t {1}, NLGroupAssignment::NO_GROUP);
    }

    for (size_t beginRow = 0; beginRow < rowCount; beginRow += ASSIGN_BATCH_ROWS) {
        const size_t endRow = std::min(rowCount, beginRow + ASSIGN_BATCH_ROWS);

        _batch.pack(keyColumns, beginRow, endRow);
        const std::vector<Key>& keys = _batch.getKeys();

        for (size_t index = 0; index < keys.size(); index++) {
            const size_t row = beginRow + index;

            if constexpr (NullAside) {
                if (_batch.isNull(index)) {
                    assignment.assignNullGroup(row, &_nullGroup);
                    continue;
                }
            }

            const Key key = keys[index];
            size_t& group = _groups[key];

            if (group == NLGroupAssignment::NO_GROUP) {
                group = assignment.createGroup(row);

                if (group != NLGroupAssignment::NO_GROUP) {
                    _groupKeys.push_back(key);
                }
            }

            assignment.setGroup(row, group);
        }
    }
}

// A grouping in a subquery run once per row clears its table once per row, so only the slots
// holding a group are reset, not the whole array
template <typename Key, bool NullAside>
void NLDirectGroupHashTable<Key, NullAside>::clear() {
    for (const Key key : _groupKeys) {
        _groups[key] = NLGroupAssignment::NO_GROUP;
    }

    _groupKeys.clear();
    _nullGroup = NLGroupAssignment::NO_GROUP;
}

template <typename Key, bool NullAside>
void NLDirectGroupHashTable<Key, NullAside>::release() {
    clear();

    _groups.clear();
    _groups.shrink_to_fit();
    _groupKeys.shrink_to_fit();
}

template <size_t Words, bool NullAside>
NLPackedGroupHashTable<Words, NullAside>::NLPackedGroupHashTable()
    : _cells(INITIAL_CELL_COUNT)
{
}

template <size_t Words, bool NullAside>
NLPackedGroupHashTable<Words, NullAside>::~NLPackedGroupHashTable() {
}

template <size_t Words, bool NullAside>
NLGroupHashTableKind NLPackedGroupHashTable<Words, NullAside>::getKind() const {
    if constexpr (NullAside) {
        return NLGroupHashTableKind::NullableFixed64;
    } else if constexpr (Words == 1) {
        return NLGroupHashTableKind::Fixed64;
    } else if constexpr (Words == 2) {
        return NLGroupHashTableKind::Fixed128;
    } else {
        return NLGroupHashTableKind::Fixed256;
    }
}

template <size_t Words, bool NullAside>
void NLPackedGroupHashTable<Words, NullAside>::assign(std::span<const Column* const> keyColumns,
                                                      NLGroupAssignment& assignment) {
    const size_t rowCount = assignment.getRowCount();

    for (size_t beginRow = 0; beginRow < rowCount; beginRow += ASSIGN_BATCH_ROWS) {
        const size_t endRow = std::min(rowCount, beginRow + ASSIGN_BATCH_ROWS);
        const size_t batchRows = endRow - beginRow;

        _batch.pack(keyColumns, beginRow, endRow);
        const std::vector<Key>& keys = _batch.getKeys();

        _batchHashes.resize(batchRows);
        std::transform(keys.begin(), keys.end(), _batchHashes.begin(), &hashPackedKey<Words>);

        const bool prefetches = _cells.size() * sizeof(Cell) > PREFETCH_TABLE_BYTES;

        for (size_t index = 0; index < batchRows; index++) {
            const size_t row = beginRow + index;

            if (prefetches && index + PREFETCH_DISTANCE < batchRows) {
                const size_t aheadSlot = _batchHashes[index + PREFETCH_DISTANCE] & (_cells.size() - 1);
                __builtin_prefetch(&_cells[aheadSlot]);
            }

            if constexpr (NullAside) {
                if (_batch.isNull(index)) {
                    assignment.assignNullGroup(row, &_nullGroup);
                    continue;
                }
            }

            const Key& key = keys[index];
            const bool continuesTheRun = (_lastGroup != NLGroupAssignment::NO_GROUP) && (key == _lastKey);

            if (!continuesTheRun) {
                _lastKey = key;
                _lastGroup = findOrCreateGroup(key, _batchHashes[index], row, assignment);
            }

            assignment.setGroup(row, _lastGroup);
        }
    }
}

template <size_t Words, bool NullAside>
void NLPackedGroupHashTable<Words, NullAside>::clear() {
    _cells.assign(INITIAL_CELL_COUNT, Cell {});
    _filledCells = 0;
    _nullGroup = NLGroupAssignment::NO_GROUP;
    _lastGroup = NLGroupAssignment::NO_GROUP;
}

template <size_t Words, bool NullAside>
void NLPackedGroupHashTable<Words, NullAside>::release() {
    clear();
    _cells.shrink_to_fit();
}

template <size_t Words, bool NullAside>
bool NLPackedGroupHashTable<Words, NullAside>::holdsChunks() const {
    return _cells.capacity() > INITIAL_CELL_COUNT;
}

template <size_t Words, bool NullAside>
size_t NLPackedGroupHashTable<Words, NullAside>::findOrCreateGroup(const Key& key,
                                                                   uint64_t hash,
                                                                   size_t row,
                                                                   NLGroupAssignment& assignment) {
    const size_t mask = _cells.size() - 1;
    size_t slot = hash & mask;

    while (true) {
        const Cell& cell = _cells[slot];

        if (cell._group == NLGroupAssignment::NO_GROUP) {
            break;
        } else if (cell._key == key) {
            return cell._group;
        }

        slot = (slot + 1) & mask;
    }

    const size_t group = assignment.createGroup(row);
    if (group == NLGroupAssignment::NO_GROUP) {
        return group;
    }

    Cell& created = _cells[slot];
    created._key = key;
    created._group = group;
    _filledCells++;

    if (2 * _filledCells > _cells.size()) {
        growCells(_cells, [](const Cell& cell) { return hashPackedKey(cell._key); });
    }

    return group;
}

NLByteKeyCells::NLByteKeyCells()
    : _cells(INITIAL_CELL_COUNT)
{
}

NLByteKeyCells::~NLByteKeyCells() {
}

template <typename CreateValue>
size_t NLByteKeyCells::findOrCreate(std::string_view key, CreateValue&& createValue) {
    const auto keepKey = [this, key]() {
        _key.clear();
        _key.append(key);
        return _key.keep();
    };

    return findOrCreateKept(key, keepKey, createValue);
}

NLSerializedKey& NLByteKeyCells::startKey() {
    _key.clear();
    return _key;
}

template <typename CreateValue>
size_t NLByteKeyCells::findOrCreateWrittenKey(CreateValue&& createValue) {
    return findOrCreateKept(_key.getBytes(), [this]() { return _key.keep(); }, createValue);
}

template <typename KeepKey, typename CreateValue>
size_t NLByteKeyCells::findOrCreateKept(std::string_view key, KeepKey&& keepKey, CreateValue&& createValue) {
    const uint64_t hash = std::hash<std::string_view> {}(key);
    const size_t slot = findSlot(key, hash);

    if (!_cells[slot].isEmpty()) {
        return _cells[slot]._value;
    }

    const std::string_view ownedKey = keepKey();
    const size_t value = createValue(ownedKey);

    Cell& created = _cells[slot];
    created._hash = hash;
    created._value = value;
    created._key = ownedKey;
    _filledCells++;

    if (2 * _filledCells > _cells.size()) {
        growCells(_cells, [](const Cell& cell) { return cell._hash; });
    }

    return value;
}

size_t NLByteKeyCells::find(std::string_view key) const {
    const uint64_t hash = std::hash<std::string_view> {}(key);

    return _cells[findSlot(key, hash)]._value;
}

[[gnu::always_inline]] inline size_t NLByteKeyCells::findSlot(std::string_view key, uint64_t hash) const {
    const size_t mask = _cells.size() - 1;
    size_t slot = hash & mask;

    while (true) {
        const Cell& cell = _cells[slot];

        if (cell.isEmpty() || (cell._hash == hash && cell._key == key)) {
            return slot;
        }

        slot = (slot + 1) & mask;
    }
}

void NLByteKeyCells::clear() {
    _cells.assign(INITIAL_CELL_COUNT, Cell {});
    _filledCells = 0;
    _keys.clear();
    _key.abandon();
}

void NLByteKeyCells::release() {
    clear();
    _cells.shrink_to_fit();
    _keys.release();
}

bool NLByteKeyCells::holdsChunks() const {
    return _cells.capacity() > INITIAL_CELL_COUNT || _keys.holdsChunks();
}

template <typename Element>
NLStringGroupHashTable<Element>::NLStringGroupHashTable() {
}

template <typename Element>
NLStringGroupHashTable<Element>::~NLStringGroupHashTable() {
}

template <typename Element>
NLGroupHashTableKind NLStringGroupHashTable<Element>::getKind() const {
    if constexpr (std::same_as<Element, std::string_view>) {
        return NLGroupHashTableKind::String;
    } else {
        return NLGroupHashTableKind::NullableString;
    }
}

template <typename Element>
void NLStringGroupHashTable<Element>::assign(std::span<const Column* const> keyColumns, NLGroupAssignment& assignment) {
    const ColumnVectorOf<Element>* input = static_cast<const ColumnVectorOf<Element>*>(keyColumns.front());
    const size_t rowCount = assignment.getRowCount();

    _createdKeys.clear();

    const auto groupOf = [&](std::string_view value, size_t row) {
        if (!assignment.createsGroups()) {
            return _cells.find(value);
        }

        return _cells.findOrCreate(value, [&](std::string_view ownedKey) {
            _createdKeys.push_back(ownedKey);
            return assignment.createGroup(row);
        });
    };

    // A row holding the very view the row before holds is in that row's group
    size_t group = NLGroupAssignment::NO_GROUP;

    if constexpr (std::same_as<Element, std::string_view>) {
        for (size_t row = 0; row < rowCount; row++) {
            if (row == 0 || !repeatsRowBefore(*input, row)) {
                group = groupOf((*input)[row], row);
            }

            assignment.setGroup(row, group);
        }
    } else {
        const ChunkVector<std::string_view>& values = input->getValues();
        size_t nullFirst = 0;

        for (const auto [first, last] : input->getPresentRuns(0, rowCount)) {
            for (size_t row = nullFirst; row < first; row++) {
                assignNullGroup(row, assignment);
            }

            for (size_t row = first; row < last; row++) {
                if (row == first || !repeatsRowBefore(*input, row)) {
                    group = groupOf(values[row], row);
                }

                assignment.setGroup(row, group);
            }

            nullFirst = last;
        }

        for (size_t row = nullFirst; row < rowCount; row++) {
            assignNullGroup(row, assignment);
        }
    }
}

template <typename Element>
void NLStringGroupHashTable<Element>::assignNullGroup(size_t row, NLGroupAssignment& assignment) {
    if (_nullGroup == NLGroupAssignment::NO_GROUP && assignment.createsGroups()) {
        _createdKeys.emplace_back();
    }

    assignment.assignNullGroup(row, &_nullGroup);
}

template <typename Element>
void NLStringGroupHashTable<Element>::appendCreatedKeyValues(Column* buffer) const {
    if constexpr (std::same_as<Element, std::string_view>) {
        ChunkVector<std::string_view>& bufferRaw = static_cast<ColumnVector<std::string_view>*>(buffer)->getRaw();
        bufferRaw.insert(bufferRaw.end(), _createdKeys.begin(), _createdKeys.end());
    } else {
        ColumnOptVector<std::string_view>* typedBuffer = static_cast<ColumnOptVector<std::string_view>*>(buffer);
        const size_t base = typedBuffer->size();
        const size_t createdCount = _createdKeys.size();

        typedBuffer->resizeValid(base + createdCount);
        ChunkVector<std::string_view>& bufferValues = typedBuffer->getValues();

        for (size_t index = 0; index < createdCount; index++) {
            if (_createdKeys[index]) {
                bufferValues[base + index] = *_createdKeys[index];
            } else {
                typedBuffer->setNull(base + index);
            }
        }
    }
}

template <typename Element>
void NLStringGroupHashTable<Element>::clear() {
    _cells.clear();
    _nullGroup = NLGroupAssignment::NO_GROUP;
}

template <typename Element>
void NLStringGroupHashTable<Element>::release() {
    clear();
    _cells.release();

    _createdKeys.clear();
    _createdKeys.shrink_to_fit();
}

NLSerializedGroupHashTable::NLSerializedGroupHashTable() {
}

NLSerializedGroupHashTable::~NLSerializedGroupHashTable() {
}

NLNumberedKey::NLNumberedKey(NLKeyAppendFunction keyAppend)
    : _keyAppend(keyAppend)
{
}

NLNumberedKey::~NLNumberedKey() {
}

void NLNumberedKey::number(const Column* column, size_t rowCount) {
    numberRows<true>(column, rowCount);
}

void NLNumberedKey::lookUp(const Column* column, size_t rowCount) {
    numberRows<false>(column, rowCount);
}

template <bool NumbersNewValues>
void NLNumberedKey::numberRows(const Column* column, size_t rowCount) {
    _rowNumbers.resize(rowCount);

    bool holdsViews = false;
    const auto numberViews = [&]<typename ViewColumn>(const ViewColumn* viewColumn) {
        holdsViews = true;

        for (size_t row = 0; row < rowCount; row++) {
            if (row > 0 && repeatsRowBefore(*viewColumn, row)) {
                _rowNumbers[row] = _rowNumbers[row - 1];
            } else {
                _rowNumbers[row] = numberOf<NumbersNewValues>(column, row);
            }
        }
    };

    dispatchViewColumn(column, Overloaded {
        [&]<typename Element>(const ColumnVector<Element>* viewColumn) { numberViews(viewColumn); },
        [&]<typename Element>(const ColumnOptVector<Element>* viewColumn) { numberViews(viewColumn); },
    });

    if (!holdsViews) {
        for (size_t row = 0; row < rowCount; row++) {
            _rowNumbers[row] = numberOf<NumbersNewValues>(column, row);
        }
    }
}

template <bool NumbersNewValues>
uint64_t NLNumberedKey::numberOf(const Column* column, size_t row) {
    NLSerializedKey& valueBytes = _numbers.startKey();
    _keyAppend(column, row, valueBytes);

    if constexpr (NumbersNewValues) {
        return _numbers.findOrCreateWrittenKey([this](std::string_view) { return _numberCount++; });
    } else {
        return _numbers.findWrittenKey();
    }
}

void NLNumberedKey::clear() {
    _numbers.clear();
    _numberCount = 0;
}

void NLNumberedKey::release() {
    clear();
    _numbers.release();

    _rowNumbers.clear();
    _rowNumbers.shrink_to_fit();
}

void NLSerializedGroupHashTable::addKey(const NLGroupHashKey& key) {
    _keyAppends.push_back(key._keyAppend);

    if (key._shape == NLGroupKeyShape::Fixed) {
        _numberedKeys.emplace_back();
    } else {
        _numberedKeys.push_back(std::make_unique<NLNumberedKey>(key._keyAppend));
    }
}

void NLSerializedGroupHashTable::assign(std::span<const Column* const> keyColumns, NLGroupAssignment& assignment) {
    const size_t rowCount = assignment.getRowCount();
    const size_t keyCount = _keyAppends.size();

    for (size_t keyIndex = 0; keyIndex < keyCount; keyIndex++) {
        NLNumberedKey* numberedKey = _numberedKeys[keyIndex].get();
        if (numberedKey && assignment.createsGroups()) {
            numberedKey->number(keyColumns[keyIndex], rowCount);
        } else if (numberedKey) {
            numberedKey->lookUp(keyColumns[keyIndex], rowCount);
        }
    }

    // A single numbered key's values are numbered in the order they first come, as the groups
    // are, so a value's number is its group
    if (keyCount == 1 && _numberedKeys.front()) {
        const NLNumberedKey& numberedKey = *_numberedKeys.front();

        for (size_t row = 0; row < rowCount; row++) {
            const size_t number = numberedKey.getNumber(row);
            if (number == assignment.getGroupCount()) {
                assignment.createGroup(row);
            }

            assignment.setGroup(row, number);
        }

        return;
    }

    for (size_t row = 0; row < rowCount; row++) {
        NLSerializedKey& rowKey = _cells.startKey();
        for (size_t keyIndex = 0; keyIndex < keyCount; keyIndex++) {
            if (const NLNumberedKey* numberedKey = _numberedKeys[keyIndex].get()) {
                const uint64_t number = numberedKey->getNumber(row);
                rowKey.append(reinterpret_cast<const char*>(&number), sizeof(number));
            } else {
                _keyAppends[keyIndex](keyColumns[keyIndex], row, rowKey);
            }
        }

        const size_t group = assignment.createsGroups()
                               ? _cells.findOrCreateWrittenKey([&](std::string_view) { return assignment.createGroup(row); })
                               : _cells.findWrittenKey();

        assignment.setGroup(row, group);
    }
}

void NLSerializedGroupHashTable::clear() {
    _cells.clear();

    for (const std::unique_ptr<NLNumberedKey>& numberedKey : _numberedKeys) {
        if (numberedKey) {
            numberedKey->clear();
        }
    }
}

void NLSerializedGroupHashTable::release() {
    _cells.release();

    for (const std::unique_ptr<NLNumberedKey>& numberedKey : _numberedKeys) {
        if (numberedKey) {
            numberedKey->release();
        }
    }
}

bool NLSerializedGroupHashTable::holdsChunks() const {
    return _cells.holdsChunks() || std::ranges::any_of(_numberedKeys, [](const std::unique_ptr<NLNumberedKey>& numberedKey) {
        return numberedKey && numberedKey->holdsChunks();
    });
}

size_t NLSerializedGroupHashTable::getByteCount() const {
    size_t bytes = _cells.getByteCount();

    for (const std::unique_ptr<NLNumberedKey>& numberedKey : _numberedKeys) {
        if (numberedKey) {
            bytes += numberedKey->getByteCount();
        }
    }

    return bytes;
}

NLGroupHashTable::NLGroupHashTable() {
}

NLGroupHashTable::~NLGroupHashTable() {
}

void NLGroupHashTable::chooseTable() {
    if (_keys.empty()) {
        _table.emplace<NLKeylessGroupHashTable>();
        return;
    }

    const NLGroupHashKey& firstKey = _keys.front();
    const bool oneKey = _keys.size() == 1;

    size_t nullableCount = 0;
    size_t valueBytes = 0;
    bool allFixed = true;

    for (const NLGroupHashKey& key : _keys) {
        allFixed = allFixed && (key._shape == NLGroupKeyShape::Fixed);
        nullableCount += key._nullable ? 1 : 0;
        valueBytes += key._packing._width;
    }

    const size_t bitmapBytes = (nullableCount + 7) / 8;
    const size_t packedBytes = bitmapBytes + valueBytes;
    const bool nullAside = oneKey && allFixed && firstKey._nullable;

    if (oneKey && firstKey._shape == NLGroupKeyShape::String) {
        if (firstKey._nullable) {
            _table.emplace<NLStringGroupHashTable<std::optional<std::string_view>>>();
        } else {
            _table.emplace<NLStringGroupHashTable<std::string_view>>();
        }
    } else if (nullAside && valueBytes <= sizeof(uint8_t)) {
        choosePackedTable<NLDirectGroupHashTable<uint8_t, true>>(0);
    } else if (nullAside && valueBytes <= sizeof(uint16_t)) {
        choosePackedTable<NLDirectGroupHashTable<uint16_t, true>>(0);
    } else if (nullAside && valueBytes <= sizeof(NLPackedKey<1>)) {
        choosePackedTable<NLPackedGroupHashTable<1, true>>(0);
    } else if (allFixed && packedBytes <= sizeof(uint8_t)) {
        choosePackedTable<NLDirectGroupHashTable<uint8_t, false>>(bitmapBytes);
    } else if (allFixed && packedBytes <= sizeof(uint16_t)) {
        choosePackedTable<NLDirectGroupHashTable<uint16_t, false>>(bitmapBytes);
    } else if (allFixed && packedBytes <= sizeof(NLPackedKey<1>)) {
        choosePackedTable<NLPackedGroupHashTable<1, false>>(bitmapBytes);
    } else if (allFixed && packedBytes <= sizeof(NLPackedKey<2>)) {
        choosePackedTable<NLPackedGroupHashTable<2, false>>(bitmapBytes);
    } else if (allFixed && packedBytes <= sizeof(NLPackedKey<4>)) {
        choosePackedTable<NLPackedGroupHashTable<4, false>>(bitmapBytes);
    } else {
        NLSerializedGroupHashTable& table = _table.emplace<NLSerializedGroupHashTable>();

        for (const NLGroupHashKey& key : _keys) {
            table.addKey(key);
        }
    }
}

const NLNumberedKey* NLGroupHashTable::getNumberedKey(size_t keyIndex) const {
    const NLSerializedGroupHashTable* serialized = std::get_if<NLSerializedGroupHashTable>(&_table);

    return serialized ? serialized->getNumberedKey(keyIndex) : nullptr;
}

bool NLGroupHashTable::keepsKeyValues() const {
    return std::visit([](const auto& table) {
        return requires(Column* buffer) { table.appendCreatedKeyValues(buffer); };
    }, _table);
}

void NLGroupHashTable::appendCreatedKeyValues(Column* buffer) const {
    std::visit([buffer](const auto& table) {
        if constexpr (requires { table.appendCreatedKeyValues(buffer); }) {
            table.appendCreatedKeyValues(buffer);
        } else {
            bioassert(false, "The group hash table keeps no key value");
        }
    }, _table);
}

size_t NLGroupHashTable::getByteCount() const {
    return std::visit([](const auto& table) { return table.getByteCount(); }, _table);
}

bool NLGroupHashTable::holdsChunks() const {
    const bool tableHoldsChunks = std::visit([](const auto& table) { return table.holdsChunks(); }, _table);

    return tableHoldsChunks || _rowGroups.getRaw().capacity() != 0 || _newGroupRows.capacity() != 0;
}

NLGroupHashTableKind NLGroupHashTable::getKind() const {
    return std::visit([](const auto& table) { return table.getKind(); }, _table);
}

void NLGroupHashTable::assign(std::span<const Column* const> keyColumns, size_t rowCount) {
    assignRows(keyColumns, rowCount, true);
}

void NLGroupHashTable::find(std::span<const Column* const> keyColumns, size_t rowCount) {
    assignRows(keyColumns, rowCount, false);
}

void NLGroupHashTable::assignRows(std::span<const Column* const> keyColumns, size_t rowCount, bool createsGroups) {
    ChunkVector<size_t>& rowGroups = _rowGroups.getRaw();
    rowGroups.resize(rowCount);
    _newGroupRows.clear();

    NLGroupAssignment assignment(rowGroups, _newGroupRows, _groupCount, createsGroups);
    std::visit([&](auto& table) { table.assign(keyColumns, assignment); }, _table);
}

void NLGroupHashTable::buildRowGroupKey(NLGroupHashKey& key) {
    key._shape = NLGroupKeyShape::Fixed;
    key._nullable = false;
    key._packing = NLKeyPacking {&packRowGroupColumn<sizeof(size_t)>, sizeof(size_t)};
    key._keyAppend = &appendRowGroupKey;
}

void NLGroupHashTable::buildNarrowRowGroupKey(NLGroupHashKey& key) {
    buildRowGroupKey(key);
    key._packing = NLKeyPacking {&packRowGroupColumn<NARROW_GROUP_INDEX_BYTES>, NARROW_GROUP_INDEX_BYTES};
}

// Without a key every row has the empty key, so its one group is there whether or not a row
// arrives: collect() over no row is the empty list, not the absence of a row
void NLGroupHashTable::clear() {
    std::visit([](auto& table) { table.clear(); }, _table);

    _groupCount = _keys.empty() ? 1 : 0;
}

void NLGroupHashTable::release() {
    clear();
    std::visit([](auto& table) { table.release(); }, _table);

    ChunkVector<size_t>& rowGroups = _rowGroups.getRaw();
    rowGroups.clear();
    rowGroups.shrink_to_fit();

    _newGroupRows.clear();
    _newGroupRows.shrink_to_fit();
}

// The values of each key start after a null bitmap of bitmapBytes, which is 0 for a table
// holding its key's nulls aside
template <typename PackedTable>
void NLGroupHashTable::choosePackedTable(size_t bitmapBytes) {
    PackedTable& table = _table.emplace<PackedTable>();

    size_t valueOffset = bitmapBytes;
    size_t nullBit = 0;

    for (const NLGroupHashKey& key : _keys) {
        NLPackedKeyColumn packed;
        packed._pack = key._packing._pack;
        packed._valueOffset = valueOffset;

        if (key._nullable) {
            packed._nullBit = nullBit;
            nullBit++;
        }

        table.addKeyColumn(packed);
        valueOffset += key._packing._width;
    }
}

namespace db {

template class NLDirectGroupHashTable<uint8_t, false>;
template class NLDirectGroupHashTable<uint8_t, true>;
template class NLDirectGroupHashTable<uint16_t, false>;
template class NLDirectGroupHashTable<uint16_t, true>;
template class NLPackedGroupHashTable<1, false>;
template class NLPackedGroupHashTable<1, true>;
template class NLPackedGroupHashTable<2, false>;
template class NLPackedGroupHashTable<4, false>;
template class NLStringGroupHashTable<std::string_view>;
template class NLStringGroupHashTable<std::optional<std::string_view>>;

}
