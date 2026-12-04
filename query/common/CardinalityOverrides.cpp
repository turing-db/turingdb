#include "CardinalityOverrides.h"

#include <algorithm>
#include <functional>
#include <tuple>

using namespace db;

namespace {

void combineHash(size_t& seed, size_t value) {
    value ^= value >> 30;
    value *= 0xbf58476d1ce4e5b9ULL;
    value ^= value >> 27;
    value *= 0x94d049bb133111ebULL;
    value ^= value >> 31;

    seed ^= value + 0x9e3779b97f4a7c15ULL + (seed << 6) + (seed >> 2);
}

void combineDegreeHash(size_t& seed, const CardinalityOverrides::DegreeKey& degree) {
    for (const EdgeTypeID edgeType : degree._edgeTypes) {
        combineHash(seed, std::hash<EdgeTypeID> {}(edgeType));
    }

    combineHash(seed, degree._isEveryType ? 1 : 0);
    combineHash(seed, degree._isOut ? 1 : 0);
}

void makeDegreeKey(const DegreeSelection& selection, CardinalityOverrides::DegreeKey& degree) {
    degree._isEveryType = selection._isEveryType;
    degree._isOut = selection._isOut;
    degree._edgeTypes.clear();

    if (!selection._isEveryType) {
        degree._edgeTypes.assign(selection._edgeTypes.begin(), selection._edgeTypes.end());
        std::ranges::sort(degree._edgeTypes);
    }
}

void makeDegreeProductKey(const LabelSet& labels,
                          const DegreeSelection& first,
                          const DegreeSelection& second,
                          CardinalityOverrides::DegreeProductKey& key) {
    key._labels = labels;
    makeDegreeKey(first, key._first);
    makeDegreeKey(second, key._second);

    if (key._second < key._first) {
        std::swap(key._first, key._second);
    }
}

template <typename Counts, typename Key>
bool findCount(const Counts& counts, const Key& key, size_t& count) {
    const auto it = counts.find(key);
    if (it == counts.end()) {
        return false;
    }

    count = it->second;
    return true;
}

}

bool CardinalityOverrides::EdgeKey::operator==(const EdgeKey& other) const {
    return _source == other._source && _edgeType == other._edgeType && _target == other._target;
}

size_t CardinalityOverrides::EdgeKey::Hash::operator()(const EdgeKey& key) const {
    size_t hash = 0;
    combineHash(hash, std::hash<LabelSet> {}(key._source));
    combineHash(hash, std::hash<std::optional<EdgeTypeID>> {}(key._edgeType));
    combineHash(hash, std::hash<LabelSet> {}(key._target));

    return hash;
}

bool CardinalityOverrides::DegreeKey::operator==(const DegreeKey& other) const {
    return _edgeTypes == other._edgeTypes && _isEveryType == other._isEveryType && _isOut == other._isOut;
}

bool CardinalityOverrides::DegreeKey::operator<(const DegreeKey& other) const {
    return std::tie(_isOut, _isEveryType, _edgeTypes) < std::tie(other._isOut, other._isEveryType, other._edgeTypes);
}

bool CardinalityOverrides::DegreeProductKey::operator==(const DegreeProductKey& other) const {
    return _labels == other._labels && _first == other._first && _second == other._second;
}

size_t CardinalityOverrides::DegreeProductKey::Hash::operator()(const DegreeProductKey& key) const {
    size_t hash = 0;
    combineHash(hash, std::hash<LabelSet> {}(key._labels));
    combineDegreeHash(hash, key._first);
    combineDegreeHash(hash, key._second);

    return hash;
}

CardinalityOverrides::CardinalityOverrides()
{
}

CardinalityOverrides::~CardinalityOverrides() {
}

void CardinalityOverrides::setNodeCount(const LabelSet& labels, size_t count) {
    _nodeCounts[labels] = count;
}

void CardinalityOverrides::setEdgeCount(const EdgeKey& key, size_t count) {
    _edgeCounts[key] = count;
}

void CardinalityOverrides::setOutEdgeCount(const LabelSet& labels, size_t count) {
    _outEdgeCounts[labels] = count;
}

void CardinalityOverrides::setInEdgeCount(const LabelSet& labels, size_t count) {
    _inEdgeCounts[labels] = count;
}

void CardinalityOverrides::setDegreeProducts(const LabelSet& labels,
                                             const DegreeSelection& first,
                                             const DegreeSelection& second,
                                             size_t sum) {
    DegreeProductKey key;
    makeDegreeProductKey(labels, first, second, key);

    _degreeProducts[key] = sum;
}

bool CardinalityOverrides::findNodeCount(const LabelSet& labels, size_t& count) const {
    return findCount(_nodeCounts, labels, count);
}

bool CardinalityOverrides::findEdgeCount(const EdgeKey& key, size_t& count) const {
    return findCount(_edgeCounts, key, count);
}

bool CardinalityOverrides::findOutEdgeCount(const LabelSet& labels, size_t& count) const {
    return findCount(_outEdgeCounts, labels, count);
}

bool CardinalityOverrides::findInEdgeCount(const LabelSet& labels, size_t& count) const {
    return findCount(_inEdgeCounts, labels, count);
}

bool CardinalityOverrides::findDegreeProducts(const LabelSet& labels,
                                              const DegreeSelection& first,
                                              const DegreeSelection& second,
                                              size_t& sum) const {
    DegreeProductKey key;
    makeDegreeProductKey(labels, first, second, key);

    return findCount(_degreeProducts, key, sum);
}
