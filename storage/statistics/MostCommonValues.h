#pragma once

#include <stddef.h>
#include <stdint.h>
#include <unordered_map>

namespace db {

class MostCommonValues {
public:
    static constexpr size_t KEPT_COUNT = 32;
    static constexpr size_t PART_MINIMUM_COUNT = 2;

    MostCommonValues();
    ~MostCommonValues();

    void insertHash(uint64_t hash);
    void merge(const MostCommonValues& other);
    void keepMostCommon(size_t keptCount, size_t minimumCount);
    void clear();

    bool operator==(const MostCommonValues& other) const;

    size_t getCount(uint64_t hash) const;
    size_t estimateCount(uint64_t hash, size_t distinctCount) const;
    size_t getKeptCount() const { return _counts.size(); }
    size_t getTotal() const { return _total; }
    size_t getThreshold() const { return _threshold; }

private:
    std::unordered_map<uint64_t, size_t> _counts;
    size_t _total {0};
    size_t _threshold {0};
};

}
