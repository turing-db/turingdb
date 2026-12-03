#include "CardinalityOverrides.h"

#include <functional>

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

void CardinalityOverrides::setOutIndexedEdgeCount(const LabelSet& labels, size_t count) {
    _outIndexedEdgeCounts[labels] = count;
}

void CardinalityOverrides::setInIndexedEdgeCount(const LabelSet& labels, size_t count) {
    _inIndexedEdgeCounts[labels] = count;
}

bool CardinalityOverrides::findNodeCount(const LabelSet& labels, size_t& count) const {
    const auto it = _nodeCounts.find(labels);
    if (it == _nodeCounts.end()) {
        return false;
    }

    count = it->second;
    return true;
}

bool CardinalityOverrides::findEdgeCount(const EdgeKey& key, size_t& count) const {
    const auto it = _edgeCounts.find(key);
    if (it == _edgeCounts.end()) {
        return false;
    }

    count = it->second;
    return true;
}

bool CardinalityOverrides::findOutIndexedEdgeCount(const LabelSet& labels, size_t& count) const {
    const auto it = _outIndexedEdgeCounts.find(labels);
    if (it == _outIndexedEdgeCounts.end()) {
        return false;
    }

    count = it->second;
    return true;
}

bool CardinalityOverrides::findInIndexedEdgeCount(const LabelSet& labels, size_t& count) const {
    const auto it = _inIndexedEdgeCounts.find(labels);
    if (it == _inIndexedEdgeCounts.end()) {
        return false;
    }

    count = it->second;
    return true;
}

bool CardinalityOverrides::namesLabelSet(const LabelSet& labels) const {
    const bool namedByNodes = _nodeCounts.contains(labels);
    const bool namedByIndexes = _outIndexedEdgeCounts.contains(labels) || _inIndexedEdgeCounts.contains(labels);
    if (namedByNodes || namedByIndexes) {
        return true;
    }

    for (const auto& [key, count] : _edgeCounts) {
        if (key._source == labels || key._target == labels) {
            return true;
        }
    }

    return false;
}
