#pragma once

#include <stddef.h>
#include <stdint.h>

#include <cstddef>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <functional>
#include <variant>
#include <vector>

#include "NLSerializedKey.h"
#include "buffers/ChunkVector.h"
#include "buffers/StringBuffer.h"
#include "columns/ColumnVector.h"

namespace db {

class Column;

// Type of handle that appends the raw bytes of one row of a column to a growing
// row-key buffer. One per column kind / value type, selected during translation,
// the same way the gather and append families are. The concatenated key of a row
// (all its columns in order) is what a serialized group hash table keys the row by:
// bytewise key equality is row equality. A null serializes to a fixed tag byte, so
// all nulls share a key and DISTINCT dedups them together, matching Cypher; a
// string serializes as a length prefix then its characters, so two rows never
// collide by concatenation (e.g. "a"+"b" versus "ab"+"").
using NLKeyAppendFunction = void (*)(const Column* column, size_t row, NLSerializedKey& key);

// Where a key column writes the keys of a batch of rows: the value of the batch's row i at
// _values + i * _valueStride, and a null as bit _nullBit of the bytes at _nulls + i * _nullStride.
// A packed key opens with its null bitmap, so both strides are the key's size; the nulls of a
// key held aside are one flag per row.
struct NLKeyPackTarget {
    std::byte* _values {nullptr};
    size_t _valueStride {0};
    std::byte* _nulls {nullptr};
    size_t _nullStride {0};
    size_t _nullBit {0};
};

// Type of handle that writes the keys of rows [beginRow, endRow) of a key column whose values
// have a fixed width: each value's bytes, normalized so two values one group takes pack alike, or
// for a null the column's null bit, its value bytes left zero. One per column kind / value type,
// selected during translation.
using NLKeyPackFunction = void (*)(const Column* column,
                                   size_t beginRow,
                                   size_t endRow,
                                   const NLKeyPackTarget& target);

// The packing of a key column's values: the handle writing them and the bytes each takes
struct NLKeyPacking {
    NLKeyPackFunction _pack {nullptr};
    size_t _width {0};

    bool operator==(const NLKeyPacking& other) const = default;
};

// What a key column's values are to a hash table: of a fixed width, which packs them into one
// integer with the other keys' values, a string, or anything else, which only serializes
enum class NLGroupKeyShape {
    Fixed,
    String,
    Other,
};

// A key column as a group hash table reads it: how its values reach the table. Two columns of one
// chunk type read alike, so any of them can key the same table.
struct NLGroupHashKey {
    NLGroupKeyShape _shape {NLGroupKeyShape::Other};
    bool _nullable {false};
    NLKeyPacking _packing;
    NLKeyAppendFunction _keyAppend {nullptr};

    bool operator==(const NLGroupHashKey& other) const = default;
};

// The table a group hash table maps the keys of its rows to groups with, chosen from the key
// columns as ClickHouse's Aggregator chooses its AggregatedDataVariants
enum class NLGroupHashTableKind {
    Keyless,
    Direct8,
    NullableDirect8,
    Direct16,
    NullableDirect16,
    Fixed64,
    NullableFixed64,
    Fixed128,
    Fixed256,
    String,
    NullableString,
    Serialized,
};

// The rows of a step mapped to their groups. A group the step creates takes the next dense index,
// and the row that created it is kept. An assignment that creates no group, as ClickHouse's
// aggregation past max_rows_to_group_by, leaves a row whose key no group holds in NO_GROUP.
class NLGroupAssignment {
public:
    static constexpr size_t NO_GROUP = std::numeric_limits<size_t>::max();

    NLGroupAssignment(std::span<size_t> groups, ChunkVector<size_t>& newGroupRows, size_t& groupCount, bool createsGroups);
    ~NLGroupAssignment();

    size_t getRowCount() const { return _groups.size(); }
    size_t getGroupCount() const { return _groupCount; }
    bool createsGroups() const { return _createsGroups; }

    void setGroup(size_t row, size_t group) { _groups[row] = group; }
    size_t createGroup(size_t row);
    void assignNullGroup(size_t row, size_t* nullGroup);

private:
    std::span<size_t> _groups;
    ChunkVector<size_t>& _newGroupRows;
    size_t& _groupCount;
    bool _createsGroups {true};
};

// The table of a group hash table without a key: every row falls in the one group of the empty key
class NLKeylessGroupHashTable {
public:
    NLGroupHashTableKind getKind() const { return NLGroupHashTableKind::Keyless; }

    void assign(std::span<const Column* const> keyColumns, NLGroupAssignment& assignment);
    void clear();
    void release();

    size_t getByteCount() const { return 0; }
    bool holdsChunks() const { return false; }
};

template <size_t Words>
struct NLPackedKey {
    uint64_t _words[Words] {};

    bool operator==(const NLPackedKey& other) const = default;
};

struct NLPackedKeyColumn {
    NLKeyPackFunction _pack {nullptr};
    size_t _valueOffset {0};
    size_t _nullBit {0};
};

// The keys of a batch of rows, each packing the values of every key column into one Key. A
// nullable column adds a bit to the null bitmap the key opens with. With NullAside there is one
// key column and it is nullable: its value alone fills the key, and its nulls are flagged beside.
template <typename Key, bool NullAside>
class NLPackedKeyBatch {
public:
    NLPackedKeyBatch();
    ~NLPackedKeyBatch();

    void addKeyColumn(const NLPackedKeyColumn& column) { _keyColumns.push_back(column); }

    void pack(std::span<const Column* const> keyColumns, size_t beginRow, size_t endRow);

    const std::vector<Key>& getKeys() const { return _keys; }
    bool isNull(size_t index) const requires NullAside { return _nulls[index] != std::byte {0}; }

private:
    std::vector<NLPackedKeyColumn> _keyColumns;
    std::vector<Key> _keys;
    std::vector<std::byte> _nulls;
};

// The table of keys that pack into one or two bytes, ClickHouse's key8 and key16: the packed key
// indexes an array of 256 or 65,536 groups, so a row is neither hashed nor probed. With NullAside
// the one key's nulls fall in a group held beside the array.
template <typename Key, bool NullAside>
class NLDirectGroupHashTable {
public:
    NLDirectGroupHashTable();
    ~NLDirectGroupHashTable();

    NLGroupHashTableKind getKind() const;

    void addKeyColumn(const NLPackedKeyColumn& column) { _batch.addKeyColumn(column); }

    void assign(std::span<const Column* const> keyColumns, NLGroupAssignment& assignment);
    void clear();
    void release();

    size_t getByteCount() const { return _groups.size() * sizeof(size_t) + _groupKeys.size() * sizeof(Key); }
    bool holdsChunks() const { return _groups.capacity() != 0 || _groupKeys.capacity() != 0; }

private:
    NLPackedKeyBatch<Key, NullAside> _batch;
    std::vector<size_t> _groups;
    std::vector<Key> _groupKeys;
    size_t _nullGroup {NLGroupAssignment::NO_GROUP};
};

// The table of keys whose values all have a fixed width, packed into one key of Words 64-bit
// words: ClickHouse's keys64, keys128 and keys256. With NullAside the one key's nulls fall in a
// group held beside the table, as ClickHouse's nullable_key64 holds them.
template <size_t Words, bool NullAside>
class NLPackedGroupHashTable {
public:
    using Key = NLPackedKey<Words>;

    NLPackedGroupHashTable();
    ~NLPackedGroupHashTable();

    NLGroupHashTableKind getKind() const;

    void addKeyColumn(const NLPackedKeyColumn& column) { _batch.addKeyColumn(column); }

    void assign(std::span<const Column* const> keyColumns, NLGroupAssignment& assignment);
    void clear();
    void release();

    size_t getByteCount() const { return _cells.size() * sizeof(Cell); }
    bool holdsChunks() const;

private:
    struct Cell {
        Key _key;
        size_t _group {NLGroupAssignment::NO_GROUP};

        bool isEmpty() const { return _group == NLGroupAssignment::NO_GROUP; }
    };

    NLPackedKeyBatch<Key, NullAside> _batch;
    std::vector<uint64_t> _batchHashes;
    ChunkVector<Cell> _cells;
    size_t _filledCells {0};
    size_t _nullGroup {NLGroupAssignment::NO_GROUP};

    Key _lastKey;
    size_t _lastGroup {NLGroupAssignment::NO_GROUP};

    size_t findOrCreateGroup(const Key& key, uint64_t hash, size_t row, NLGroupAssignment& assignment);
};

// The cells of a table keyed by bytes: each holds a value, a copy of its key's bytes and their
// hash. A group table's value is a group, a numbered key's the number of a value.
class NLByteKeyCells {
public:
    static constexpr size_t NO_VALUE = std::numeric_limits<size_t>::max();

    NLByteKeyCells();
    ~NLByteKeyCells();

    // The value of @param key, or the one @param createValue returns, given the cell's copy of
    // the key, for a key no cell holds
    template <typename CreateValue>
    size_t findOrCreate(std::string_view key, CreateValue&& createValue);

    // The key findOrCreateWrittenKey looks up, written straight into the arena the cells keep
    // their keys in, so a new key stays where it was written
    NLSerializedKey& startKey();

    template <typename CreateValue>
    size_t findOrCreateWrittenKey(CreateValue&& createValue);

    // The value of @param key, or NO_VALUE for a key no cell holds
    size_t find(std::string_view key) const;
    size_t findWrittenKey() const { return find(_key.getBytes()); }

    void clear();
    void release();

    size_t getByteCount() const { return _cells.size() * sizeof(Cell) + _keys.getByteCount(); }
    bool holdsChunks() const;

private:
    struct Cell {
        uint64_t _hash {0};
        size_t _value {NO_VALUE};
        std::string_view _key;

        bool isEmpty() const { return _value == NO_VALUE; }
    };

    ChunkVector<Cell> _cells;
    size_t _filledCells {0};
    StringBuffer _keys;
    NLSerializedKey _key {&_keys};

    template <typename KeepKey, typename CreateValue>
    size_t findOrCreateKept(std::string_view key, KeepKey&& keepKey, CreateValue&& createValue);

    // The slot of the cell holding @param key, or of the empty cell it would take
    size_t findSlot(std::string_view key, uint64_t hash) const;
};

// The table of one string key, ClickHouse's key_string. Element is the column's element, a
// string or a nullable one, whose nulls fall in a group held beside the table.
template <typename Element>
class NLStringGroupHashTable {
public:
    NLStringGroupHashTable();
    ~NLStringGroupHashTable();

    NLGroupHashTableKind getKind() const;

    void assign(std::span<const Column* const> keyColumns, NLGroupAssignment& assignment);
    void clear();
    void release();

    size_t getByteCount() const { return _cells.getByteCount(); }
    bool holdsChunks() const { return _cells.holdsChunks() || _createdKeys.capacity() != 0; }

    // Append to @param buffer the table's copy of the key of each group the last assign created
    void appendCreatedKeyValues(Column* buffer) const;

private:
    NLByteKeyCells _cells;
    size_t _nullGroup {NLGroupAssignment::NO_GROUP};
    std::vector<Element> _createdKeys;

    void assignNullGroup(size_t row, NLGroupAssignment& assignment);
};

// The values a key column has taken, numbered in the order they first appear: a row's key holds
// the number of its value rather than its bytes, and a row holding the very view the row before
// it holds is not serialized again
class NLNumberedKey {
public:
    static constexpr uint64_t NO_NUMBER = NLByteKeyCells::NO_VALUE;

    explicit NLNumberedKey(NLKeyAppendFunction keyAppend);
    ~NLNumberedKey();

    void number(const Column* column, size_t rowCount);

    // The numbers the values of the rows already have, NO_NUMBER for a value never numbered
    void lookUp(const Column* column, size_t rowCount);

    uint64_t getNumber(size_t row) const { return _rowNumbers[row]; }
    void clear();
    void release();

    size_t getByteCount() const { return _numbers.getByteCount() + _rowNumbers.size() * sizeof(uint64_t); }
    bool holdsChunks() const { return _numbers.holdsChunks() || _rowNumbers.capacity() != 0; }

private:
    NLKeyAppendFunction _keyAppend {nullptr};
    NLByteKeyCells _numbers;
    size_t _numberCount {0};
    ChunkVector<uint64_t> _rowNumbers;

    template <bool NumbersNewValues>
    void numberRows(const Column* column, size_t rowCount);

    template <bool NumbersNewValues>
    uint64_t numberOf(const Column* column, size_t row);
};

// The table of keys no other table holds - a list, a map, a cell, a string beside another key -
// ClickHouse's serialized: a row's key is serialized column by column into bytes.
class NLSerializedGroupHashTable {
public:
    NLSerializedGroupHashTable();
    ~NLSerializedGroupHashTable();

    NLGroupHashTableKind getKind() const { return NLGroupHashTableKind::Serialized; }

    void addKey(const NLGroupHashKey& key);

    void assign(std::span<const Column* const> keyColumns, NLGroupAssignment& assignment);
    void clear();
    void release();

    size_t getByteCount() const;
    bool holdsChunks() const;

    // The numbers the last assign gave the rows' values of that key, or null for a key keyed
    // by its bytes
    const NLNumberedKey* getNumberedKey(size_t keyIndex) const { return _numberedKeys[keyIndex].get(); }

private:
    std::vector<NLKeyAppendFunction> _keyAppends;
    std::vector<std::unique_ptr<NLNumberedKey>> _numberedKeys;
    NLByteKeyCells _cells;
};

// Maps the keys of each row of a step to the dense index of its group, 0, 1, 2... in the order
// the groups appear, through a table chosen from the key columns once they are all added
class NLGroupHashTable {
public:
    NLGroupHashTable();
    ~NLGroupHashTable();

    void addKey(const NLGroupHashKey& key) { _keys.push_back(key); }
    const std::vector<NLGroupHashKey>& getKeys() const { return _keys; }

    void chooseTable();
    NLGroupHashTableKind getKind() const;

    // Map each of the rowCount rows of keyColumns, one chunk per key, to its group, creating a
    // group for each key seen for the first time
    void assign(std::span<const Column* const> keyColumns, size_t rowCount);

    // assign creating no group: a row whose key no group holds is in NLGroupAssignment::NO_GROUP
    void find(std::span<const Column* const> keyColumns, size_t rowCount);

    // The group of each row the last assign mapped, and the rows that created a group, in order
    const ColumnVector<size_t>* getRowGroupColumn() const { return &_rowGroups; }
    std::span<const size_t> getRowGroups() const { return _rowGroups.getRaw(); }
    const ChunkVector<size_t>& getNewGroupRows() const { return _newGroupRows; }

    // Key a column of group indices, such as getRowGroupColumn's, in another table
    static void buildRowGroupKey(NLGroupHashKey& key);

    // The same key packed in the low 6 bytes of a group index, so a value of up to 8 bytes and
    // its null bit pack beside it in 16
    static void buildNarrowRowGroupKey(NLGroupHashKey& key);

    size_t getGroupCount() const { return _groupCount; }

    // The bytes the table holds: its cells and its copies of the keys
    size_t getByteCount() const;

    // Whether the table holds chunks a table just made does not: the cells it grew, copies of
    // keys, the groups of a chunk of rows
    bool holdsChunks() const;

    // The numbers the last assign gave the values of that key, or null when the table keys
    // them by their bytes
    const NLNumberedKey* getNumberedKey(size_t keyIndex) const;

    // Whether the table keeps a copy of each group's key value, which the group table then
    // views rather than copies again
    bool keepsKeyValues() const;

    // Append to @param buffer the key value of each group the last assign created
    void appendCreatedKeyValues(Column* buffer) const;

    void clear();
    void release();

private:
    using Table = std::variant<NLKeylessGroupHashTable,
                               NLDirectGroupHashTable<uint8_t, false>,
                               NLDirectGroupHashTable<uint8_t, true>,
                               NLDirectGroupHashTable<uint16_t, false>,
                               NLDirectGroupHashTable<uint16_t, true>,
                               NLPackedGroupHashTable<1, false>,
                               NLPackedGroupHashTable<1, true>,
                               NLPackedGroupHashTable<2, false>,
                               NLPackedGroupHashTable<4, false>,
                               NLStringGroupHashTable<std::string_view>,
                               NLStringGroupHashTable<std::optional<std::string_view>>,
                               NLSerializedGroupHashTable>;

    std::vector<NLGroupHashKey> _keys;
    Table _table;
    size_t _groupCount {0};
    ColumnVector<size_t> _rowGroups;
    ChunkVector<size_t> _newGroupRows;

    template <typename PackedTable>
    void choosePackedTable(size_t bitmapBytes);

    void assignRows(std::span<const Column* const> keyColumns, size_t rowCount, bool createsGroups);
};

}
