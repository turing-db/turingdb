#include "NLHashJoinIndex.h"

#include <algorithm>

using namespace db;

namespace {

constexpr size_t minimumBucketCount = 16;

}

NLHashJoinIndex::NLHashJoinIndex() {
}

NLHashJoinIndex::~NLHashJoinIndex() {
}

void NLHashJoinIndex::clear() {
    _hashes.clear();
    _nextGroups.clear();
    _nextInGroup.clear();
    _groupTails.clear();
    _buckets.clear();
    _groupCount = 0;
}

void NLHashJoinIndex::release() {
    clear();
    _hashes.shrink_to_fit();
    _nextGroups.shrink_to_fit();
    _nextInGroup.shrink_to_fit();
    _groupTails.shrink_to_fit();
    _buckets.shrink_to_fit();
}

bool NLHashJoinIndex::holdsChunks() const {
    return _hashes.capacity() != 0
        || _nextGroups.capacity() != 0
        || _nextInGroup.capacity() != 0
        || _groupTails.capacity() != 0
        || _buckets.capacity() != 0;
}

void NLHashJoinIndex::addRows(size_t count) {
    const size_t rowCount = _hashes.size() + count;

    _hashes.resize(rowCount);
    _nextGroups.resize(rowCount);
    _nextInGroup.resize(rowCount);
    _groupTails.resize(rowCount);
}

void NLHashJoinIndex::openGroup(size_t row, uint64_t hash) {
    _hashes[row] = hash;
    _nextInGroup[row] = noRow;
    _groupTails[row] = row;
    _groupCount++;

    if (_groupCount > _buckets.size()) {
        growBuckets();
    }

    chainGroup(row, hash);
}

void NLHashJoinIndex::addToGroup(size_t head, size_t row) {
    _nextInGroup[row] = noRow;

    _nextInGroup[_groupTails[head]] = row;
    _groupTails[head] = row;
}

size_t NLHashJoinIndex::getFirstGroup(uint64_t hash) const {
    if (_buckets.empty()) {
        return noRow;
    }

    return _buckets[hash & (_buckets.size() - 1)];
}

// The array grows in place, within the capacity a clear keeps: doubling splits each bucket's
// chain between it and the bucket the old count past it
void NLHashJoinIndex::growBuckets() {
    const size_t oldCount = _buckets.size();
    const size_t bucketCount = std::max(minimumBucketCount, oldCount * 2);
    _buckets.resize(bucketCount, noRow);

    for (size_t bucket = 0; bucket < oldCount; bucket++) {
        size_t head = _buckets[bucket];
        _buckets[bucket] = noRow;

        while (head != noRow) {
            const size_t next = _nextGroups[head];
            chainGroup(head, _hashes[head]);
            head = next;
        }
    }
}

void NLHashJoinIndex::chainGroup(size_t head, uint64_t hash) {
    const size_t bucket = hash & (_buckets.size() - 1);

    _nextGroups[head] = _buckets[bucket];
    _buckets[bucket] = head;
}
