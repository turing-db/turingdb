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

void MostCommonValues::keepMostCommon(size_t keptCount, size_t minimumCount) {
    std::vector<std::pair<uint64_t, size_t>> entries;
    size_t largestDropped = 0;
    for (const auto& [hash, count] : _counts) {
        if (count < minimumCount) {
            largestDropped = std::max(largestDropped, count);
        } else {
            entries.emplace_back(hash, count);
        }
    }

    if (entries.size() > keptCount) {
        const auto isMoreCommon = [](const std::pair<uint64_t, size_t>& a, const std::pair<uint64_t, size_t>& b) {
            if (a.second != b.second) {
                return a.second > b.second;
            }

            return a.first < b.first;
        };

        std::ranges::nth_element(entries, entries.begin() + keptCount, isMoreCommon);
        largestDropped = std::max(largestDropped, entries[keptCount].second);
        entries.resize(keptCount);
    }

    _threshold += largestDropped;

    std::unordered_map<uint64_t, size_t> kept(entries.begin(), entries.end());
    _counts.swap(kept);
}

size_t MostCommonValues::estimateCount(uint64_t hash, size_t distinctCount) const {
    const size_t commonCount = getCount(hash);
    if (commonCount != 0) {
        return commonCount;
    }

    size_t commonTotal = 0;
    for (const auto& [commonHash, count] : _counts) {
        commonTotal += count;
    }

    const size_t restTotal = _total - commonTotal;
    if (restTotal == 0) {
        return 0;
    }

    const size_t commonDistinct = _counts.size();
    const size_t restDistinct = distinctCount > commonDistinct ? distinctCount - commonDistinct : 1;
    const size_t restAverage = (restTotal + restDistinct - 1) / restDistinct;

    return std::min(restAverage, _threshold);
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
