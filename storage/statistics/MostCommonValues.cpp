#include "MostCommonValues.h"

#include <algorithm>
#include <utility>
#include <vector>

using namespace db;

MostCommonValues::MostCommonValues()
{
}

MostCommonValues::~MostCommonValues() {
}

void MostCommonValues::insertHash(uint64_t hash) {
    _counts[hash]++;
    _total++;
}

void MostCommonValues::merge(const MostCommonValues& other) {
    for (const auto& [hash, count] : other._counts) {
        _counts[hash] += count;
    }

    _total += other._total;
    _threshold += other._threshold;
}

void MostCommonValues::keepMostCommon(size_t keptCount) {
    if (_counts.size() <= keptCount) {
        return;
    }

    std::vector<std::pair<uint64_t, size_t>> entries(_counts.begin(), _counts.end());

    const auto isMoreCommon = [](const std::pair<uint64_t, size_t>& a, const std::pair<uint64_t, size_t>& b) {
        if (a.second != b.second) {
            return a.second > b.second;
        }

        return a.first < b.first;
    };

    std::ranges::nth_element(entries, entries.begin() + keptCount, isMoreCommon);

    _threshold += entries[keptCount].second;

    _counts.clear();
    _counts.insert(entries.begin(), entries.begin() + keptCount);
}

void MostCommonValues::clear() {
    _counts.clear();
    _total = 0;
    _threshold = 0;
}

bool MostCommonValues::operator==(const MostCommonValues& other) const {
    return _counts == other._counts && _total == other._total && _threshold == other._threshold;
}

size_t MostCommonValues::getCount(uint64_t hash) const {
    const auto it = _counts.find(hash);
    if (it == _counts.end()) {
        return 0;
    }

    return it->second;
}
