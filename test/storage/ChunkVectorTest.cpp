#include <gtest/gtest.h>

#include <stdint.h>

#include <algorithm>
#include <random>
#include <string>
#include <type_traits>
#include <vector>

#include "buffers/ChunkCache.h"
#include "buffers/ChunkVector.h"
#include "TuringException.h"

using namespace db;

namespace {

struct WideValue {
    int64_t _first {7};
    int64_t _second {-1};
    int64_t _third {0};

    bool operator==(const WideValue&) const = default;
};

static_assert(std::is_same_v<ChunkVector<uint64_t>, TrivialChunkVector<uint64_t>>);
static_assert(std::is_same_v<ChunkVector<std::string>, std::vector<std::string, ChunkAllocator<std::string>>>);
static_assert(std::is_trivially_copyable_v<WideValue>);
static_assert(!std::is_trivially_default_constructible_v<WideValue>);

constexpr size_t LARGEST_BYTES = 3 * ChunkCache::MIN_BLOCK_BYTES;
constexpr size_t OPERATION_COUNT = 3000;

template <typename T>
T makeValue(uint64_t seed) {
    if constexpr (std::is_same_v<T, WideValue>) {
        return WideValue {static_cast<int64_t>(seed), static_cast<int64_t>(seed * 3), static_cast<int64_t>(seed ^ 0x5555)};
    } else {
        return static_cast<T>(seed * 2654435761u);
    }
}

// TrivialChunkVector grows by libstdc++'s rule. Another library's vector grows by its own, so
// its capacity is not the one to expect.
#ifdef __GLIBCXX__
constexpr bool STD_VECTOR_GROWS_BY_THE_SAME_RULE = true;
#else
constexpr bool STD_VECTOR_GROWS_BY_THE_SAME_RULE = false;
#endif

template <typename T>
void expectSame(const TrivialChunkVector<T>& actual, const std::vector<T>& expected) {
    ASSERT_EQ(actual.size(), expected.size());
    if (STD_VECTOR_GROWS_BY_THE_SAME_RULE) {
        ASSERT_EQ(actual.capacity(), expected.capacity());
    } else {
        ASSERT_GE(actual.capacity(), actual.size());
    }

    ASSERT_TRUE(std::equal(actual.begin(), actual.end(), expected.begin()));
}

// Runs the same random operations on a TrivialChunkVector and on a std::vector, sizes crossing
// the cache's smallest block both ways, and compares contents, size and capacity after each one.
// Where the standard leaves an argument that refers into the vector undefined, std::vector gets
// a copy of it and the TrivialChunkVector gets the reference.
template <typename T>
void runAgainstStdVector(uint64_t seed) {
    constexpr size_t largestSize = LARGEST_BYTES / sizeof(T);

    std::mt19937_64 random(seed);
    const auto below = [&random](size_t bound) {
        return bound == 0 ? size_t {0} : static_cast<size_t>(random() % bound);
    };

    TrivialChunkVector<T> values;
    std::vector<T> expected;
    TrivialChunkVector<T> other;
    std::vector<T> otherExpected;

    for (size_t step = 0; step < OPERATION_COUNT; step++) {
        const size_t size = expected.size();
        const size_t room = largestSize > size ? largestSize - size : 0;
        const T value = makeValue<T>(random());

        switch (random() % 22) {
            case 0:
                values.push_back(value);
                expected.push_back(value);
            break;
            case 1:
                if (size != 0) {
                    const size_t index = below(size);
                    values.push_back(values[index]);
                    expected.push_back(expected[index]);
                }
            break;
            case 2:
                values.emplace_back(value);
                expected.emplace_back(value);
            break;
            case 3: {
                const size_t count = std::min(below(room + 1), other.size());
                values.insert(values.end(), other.begin(), other.begin() + count);
                expected.insert(expected.end(), otherExpected.begin(), otherExpected.begin() + count);
            }
            break;
            case 4: {
                const size_t position = below(size + 1);
                std::vector<T> source(below(room / 4 + 1));
                for (T& element : source) {
                    element = makeValue<T>(random());
                }
                values.insert(values.begin() + position, source.begin(), source.end());
                expected.insert(expected.begin() + position, source.begin(), source.end());
            }
            break;
            case 5: {
                const size_t first = below(size + 1);
                const size_t last = first + below(std::min(size - first, room) + 1);
                values.insert(values.end(), values.begin() + first, values.begin() + last);
                const std::vector<T> copy(expected.begin() + first, expected.begin() + last);
                expected.insert(expected.end(), copy.begin(), copy.end());
            }
            break;
            case 6:
                if (size != 0) {
                    const size_t position = below(size + 1);
                    const size_t index = below(size);
                    const size_t count = below(room / 4 + 1);
                    values.insert(values.begin() + position, count, values[index]);
                    expected.insert(expected.begin() + position, count, expected[index]);
                }
            break;
            case 7: {
                const size_t count = below(largestSize + 1);
                values.assign(count, value);
                expected.assign(count, value);
            }
            break;
            case 8:
                if (size != 0) {
                    const size_t index = below(size);
                    const size_t count = below(largestSize + 1);
                    values.assign(count, values[index]);
                    const T copy = expected[index];
                    expected.assign(count, copy);
                }
            break;
            case 9: {
                std::vector<T> source(below(largestSize + 1));
                for (T& element : source) {
                    element = makeValue<T>(random());
                }
                values.assign(source.begin(), source.end());
                expected.assign(source.begin(), source.end());
            }
            break;
            case 10: {
                const size_t first = below(size + 1);
                values.assign(values.begin() + first, values.end());
                const std::vector<T> copy(expected.begin() + first, expected.end());
                expected.assign(copy.begin(), copy.end());
            }
            break;
            case 11: {
                const size_t count = below(size + 1);
                values.erase(values.begin(), values.begin() + count);
                expected.erase(expected.begin(), expected.begin() + count);
            }
            break;
            case 12: {
                const size_t first = below(size + 1);
                const size_t last = first + below(size - first + 1);
                values.erase(values.begin() + first, values.begin() + last);
                expected.erase(expected.begin() + first, expected.begin() + last);
            }
            break;
            case 13: {
                const size_t count = below(largestSize + 1);
                values.resize(count);
                expected.resize(count);
            }
            break;
            case 14: {
                const size_t count = below(largestSize + 1);
                if (size != 0 && random() % 2 == 0) {
                    const size_t index = below(size);
                    values.resize(count, values[index]);
                    expected.resize(count, expected[index]);
                } else {
                    values.resize(count, value);
                    expected.resize(count, value);
                }
            }
            break;
            case 15: {
                const size_t count = below(largestSize + 1);
                values.reserve(count);
                expected.reserve(count);
            }
            break;
            case 16:
                values.clear();
                expected.clear();
            break;
            case 17:
                values.swap(other);
                expected.swap(otherExpected);
            break;
            case 18:
                other = values;
                otherExpected = expected;
            break;
            case 19: {
                TrivialChunkVector<T> copied(values);
                std::vector<T> copiedExpected(expected);
                values = std::move(other);
                expected = std::move(otherExpected);
                other = std::move(copied);
                otherExpected = std::move(copiedExpected);
            }
            break;
            case 20:
                if (size != 0) {
                    values.pop_back();
                    expected.pop_back();
                }
            break;
            case 21: {
                const size_t count = below(room + 1);
                const size_t written = below(count + 1);
                T* first = values.appendUninitialized(count);
                expected.insert(expected.end(), count, T {});

                for (size_t index = 0; index < written; index++) {
                    const T element = makeValue<T>(random());
                    first[index] = element;
                    expected[size + index] = element;
                }

                values.truncate(size + written);
                expected.resize(size + written);
            }
            break;
        }

        expectSame(values, expected);
        expectSame(other, otherExpected);
        if (::testing::Test::HasFatalFailure()) {
            FAIL() << "after step " << step << " of seed " << seed;
        }
    }
}

}

TEST(ChunkVectorTest, matchesStdVectorOnBytes) {
    for (const uint64_t seed : {1u, 2u, 3u}) {
        runAgainstStdVector<uint8_t>(seed);
        if (HasFatalFailure()) {
            return;
        }
    }
}

TEST(ChunkVectorTest, matchesStdVectorOnWords) {
    for (const uint64_t seed : {4u, 5u, 6u}) {
        runAgainstStdVector<uint64_t>(seed);
        if (HasFatalFailure()) {
            return;
        }
    }
}

TEST(ChunkVectorTest, matchesStdVectorOnValuesWithDefaults) {
    for (const uint64_t seed : {7u, 8u, 9u}) {
        runAgainstStdVector<WideValue>(seed);
        if (HasFatalFailure()) {
            return;
        }
    }
}

TEST(ChunkVectorTest, valueInitialisesWhatAResizeAdds) {
    TrivialChunkVector<WideValue> values(3);
    values[0] = makeValue<WideValue>(11);
    values[2] = makeValue<WideValue>(12);

    values.resize(1);
    values.resize(4);

    EXPECT_EQ(values[0], makeValue<WideValue>(11));
    for (size_t index = 1; index < values.size(); index++) {
        EXPECT_EQ(values[index], WideValue {});
    }
}

TEST(ChunkVectorTest, keepsWhatIsWrittenInRoomTakenForAppends) {
    constexpr size_t smallestBlockValues = ChunkCache::MIN_BLOCK_BYTES / sizeof(uint64_t);

    for (const size_t start : {size_t {0}, size_t {100}, smallestBlockValues - 1, smallestBlockValues + 5}) {
        for (const size_t room : {size_t {1}, size_t {64}, smallestBlockValues, 3 * smallestBlockValues}) {
            for (const size_t written : {size_t {0}, room / 2, room}) {
                TrivialChunkVector<uint64_t> values;
                std::vector<uint64_t> expected;

                for (size_t index = 0; index < start; index++) {
                    values.push_back(index);
                    expected.push_back(index);
                }

                uint64_t* first = values.appendUninitialized(room);
                ASSERT_EQ(values.size(), start + room);

                for (size_t index = 0; index < written; index++) {
                    first[index] = start + index;
                    expected.push_back(start + index);
                }

                values.truncate(start + written);

                ASSERT_EQ(values.size(), expected.size());
                ASSERT_TRUE(std::equal(values.begin(), values.end(), expected.begin()))
                    << "start " << start << ", room " << room << ", written " << written;
            }
        }
    }
}

TEST(ChunkVectorTest, refusesATruncateThatGrows) {
    TrivialChunkVector<uint64_t> values {1, 2, 3};

    EXPECT_THROW(values.truncate(4), TuringException);
    EXPECT_EQ(values.size(), 3u);

    values.truncate(3);
    EXPECT_EQ(values, (TrivialChunkVector<uint64_t> {1, 2, 3}));
}

TEST(ChunkVectorTest, comparesValueByValue) {
    const TrivialChunkVector<uint64_t> values {1, 2, 3};
    TrivialChunkVector<uint64_t> same;
    same.reserve(10);
    same.assign({1, 2, 3});

    EXPECT_EQ(values, same);
    EXPECT_NE(values, (TrivialChunkVector<uint64_t> {1, 2}));
    EXPECT_NE(values, (TrivialChunkVector<uint64_t> {1, 2, 4}));
}

TEST(ChunkVectorTest, takesACacheBlockOnceItGrowsPastTheSmallestBlock) {
    if (ChunkCache::bypasses()) {
        GTEST_SKIP() << "the chunk cache is bypassed";
    }

    constexpr size_t smallestBlockValues = ChunkCache::MIN_BLOCK_BYTES / sizeof(uint64_t);
    TrivialChunkVector<uint64_t> values;
    const size_t before = ChunkCache::getThreadBlockCount();

    while (values.capacity() < smallestBlockValues) {
        values.push_back(values.size());
    }
    EXPECT_EQ(ChunkCache::getThreadBlockCount() - before, 1u);

    while (values.size() < values.capacity()) {
        values.push_back(values.size());
    }
    values.push_back(values.size());
    EXPECT_EQ(ChunkCache::getThreadBlockCount() - before, 2u);

    for (size_t index = 0; index < values.size(); index++) {
        ASSERT_EQ(values[index], index);
    }
}

TEST(ChunkVectorTest, leavesTheCacheWhenACopyIsSmall) {
    if (ChunkCache::bypasses()) {
        GTEST_SKIP() << "the chunk cache is bypassed";
    }

    constexpr size_t smallestBlockValues = ChunkCache::MIN_BLOCK_BYTES / sizeof(uint64_t);
    TrivialChunkVector<uint64_t> large(4 * smallestBlockValues, 5);
    large.resize(10);

    const size_t before = ChunkCache::getThreadBlockCount();
    const TrivialChunkVector<uint64_t> copy(large);
    EXPECT_EQ(copy.capacity(), 10u);
    EXPECT_EQ(ChunkCache::getThreadBlockCount(), before);

    large.assign(3, 6);
    EXPECT_EQ(large.capacity(), 4 * smallestBlockValues);
    EXPECT_EQ(ChunkCache::getThreadBlockCount(), before);

    TrivialChunkVector<uint64_t> small(copy);
    const TrivialChunkVector<uint64_t> grown(2 * smallestBlockValues, 7);
    small = grown;
    EXPECT_EQ(small.capacity(), 2 * smallestBlockValues);
    EXPECT_EQ(ChunkCache::getThreadBlockCount() - before, 2u);
    EXPECT_TRUE(std::equal(small.begin(), small.end(), grown.begin(), grown.end()));
}
