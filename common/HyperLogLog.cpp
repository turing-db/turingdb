#include "HyperLogLog.h"

#include <math.h>
#include <algorithm>
#include <bit>

using namespace db;

HyperLogLog::HyperLogLog() {
}

HyperLogLog::~HyperLogLog() {
}

void HyperLogLog::insertHash(uint64_t hash) {
    const size_t bucket = hash >> (64 - BUCKET_BITS);
    const uint8_t rank = std::min(std::countl_zero(hash << BUCKET_BITS), static_cast<int>(64 - BUCKET_BITS)) + 1;

    raiseBucket(bucket, rank);
}

void HyperLogLog::merge(const HyperLogLog& other) {
    for (size_t bucket = 0; bucket < BUCKET_COUNT; bucket++) {
        raiseBucket(bucket, other._buckets[bucket]);
    }
}

void HyperLogLog::raiseBucket(size_t bucket, uint8_t rank) {
    const uint8_t currentRank = _buckets[bucket];

    if (rank > currentRank) {
        _reciprocalSum -= std::ldexp(1.0, -currentRank);
        _reciprocalSum += std::ldexp(1.0, -rank);
        _buckets[bucket] = rank;

        if (currentRank == 0) {
            _emptyBucketCount--;
        }
    }
}

size_t HyperLogLog::getDistinct() const {
    const double bucketCount = static_cast<double>(BUCKET_COUNT);
    const size_t rawEstimate = static_cast<size_t>(ALPHA * bucketCount * bucketCount / _reciprocalSum);

    const bool isSmallRange = rawEstimate <= 2.5 * bucketCount && _emptyBucketCount > 0;
    if (isSmallRange) {
        return static_cast<size_t>(bucketCount * std::log(bucketCount / static_cast<double>(_emptyBucketCount)));
    } else {
        return rawEstimate;
    }
}
