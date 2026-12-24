#pragma once

#include <stddef.h>
#include <stdint.h>
#include <array>

namespace db {

class HyperLogLog {
public:
    HyperLogLog();
    ~HyperLogLog();

    void insertHash(uint64_t hash);
    void merge(const HyperLogLog& other);
    size_t getDistinct() const;

private:
    static constexpr size_t BUCKET_BITS = 10;
    static constexpr size_t BUCKET_COUNT = 1 << BUCKET_BITS;
    static constexpr double ALPHA = 0.7213 / (1.0 + 1.079 / static_cast<double>(BUCKET_COUNT));

    std::array<uint8_t, BUCKET_COUNT> _buckets {};
    double _reciprocalSum {BUCKET_COUNT};
    size_t _emptyBucketCount {BUCKET_COUNT};

    void raiseBucket(size_t bucket, uint8_t rank);
};

}
