#include <gtest/gtest.h>

#include <stddef.h>

#include <algorithm>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "NLSerializedKey.h"
#include "QueryInterpreterV3.h"

#include "buffers/StringBuffer.h"
#include "iterators/ChunkConfig.h"

#include "IRTestRows.h"
#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr size_t KEY_COUNT = 150;
constexpr size_t TEXT_STEP = 61;

void keepKeys(NLSerializedKey& written, const std::vector<std::string>& keys, std::vector<std::string_view>& keptKeys) {
    for (const std::string& key : keys) {
        written.clear();
        written.append(key);
        keptKeys.push_back(written.keep());
    }
}

void expectKeptKeys(const std::vector<std::string>& keys, const std::vector<std::string_view>& keptKeys) {
    ASSERT_EQ(keptKeys.size(), keys.size());

    for (size_t index = 0; index < keys.size(); index++) {
        EXPECT_EQ(keptKeys[index], keys[index]) << index;
    }
}

}

// Grouping keys serialized into the hash table's arena: keys that cross its chunks, keys larger than
// a chunk, keys met again in later chunks, and tables cleared between the runs of a call
class SerializedKeyInPlaceTest : public WriteQueryTest {
protected:
    void expectRowsInOrderInEveryChunking(std::string_view query, const Rows& expected) {
        for (const size_t chunkSize : {size_t {2}, size_t {7}, ChunkConfig::CHUNK_SIZE}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(chunkSize);

            expectRowsInOrder(query, expected);
        }

        _interpreter->setChunkSize(ChunkConfig::CHUNK_SIZE);
    }

    // The key k's text, k * TEXT_STEP characters of a text longer than any chunk of the arena
    static std::string textOf(std::string_view key) {
        return "substring('" + std::string(KEY_COUNT * TEXT_STEP, 'x') + "', 0, " + std::string(key) + " * " + std::to_string(TEXT_STEP) + ")";
    }

    // One row per key, in the order @param keyAt gives them, each counted @param count times
    template <typename KeyAt>
    static void keyRows(size_t keyCount, KeyAt keyAt, size_t count, Rows& rows) {
        for (size_t index = 0; index < keyCount; index++) {
            const size_t key = keyAt(index);
            rows.push_back({std::to_string(key), std::to_string(key * TEXT_STEP), std::to_string(count)});
        }
    }
};

TEST_F(SerializedKeyInPlaceTest, groupsByAnIntegerAndATextThatGrows) {
    Rows expected;
    keyRows(KEY_COUNT, [](size_t index) { return index; }, 3, expected);

    expectRowsInOrderInEveryChunking("UNWIND range(0, 449) AS i WITH i % 150 AS k WITH k, " + textOf("k") + " AS s, count(*) AS c "
                                     "RETURN k, size(s), c",
                                     expected);
}

TEST_F(SerializedKeyInPlaceTest, groupsByAnIntegerAndATextThatShrinks) {
    Rows expected;
    keyRows(KEY_COUNT, [](size_t index) { return KEY_COUNT - 1 - index; }, 3, expected);

    expectRowsInOrderInEveryChunking("UNWIND range(0, 449) AS i WITH 149 - i % 150 AS k WITH k, " + textOf("k") + " AS s, count(*) AS c "
                                     "RETURN k, size(s), c",
                                     expected);
}

TEST_F(SerializedKeyInPlaceTest, groupsByAListKey) {
    Rows expected;
    keyRows(KEY_COUNT, [](size_t index) { return KEY_COUNT - 1 - index; }, 3, expected);

    expectRowsInOrderInEveryChunking("UNWIND range(0, 449) AS i WITH 149 - i % 150 AS k WITH [k, " + textOf("k") + "] AS l, count(*) AS c "
                                     "RETURN l[0], size(l[1]), c",
                                     expected);
}

TEST_F(SerializedKeyInPlaceTest, groupsByAListBesideAnInteger) {
    Rows expected;
    keyRows(KEY_COUNT, [](size_t index) { return index; }, 3, expected);

    expectRowsInOrderInEveryChunking("UNWIND range(0, 449) AS i WITH i % 150 AS k WITH k, [" + textOf("k") + "] AS l, count(*) AS c "
                                     "RETURN k, size(l[0]), c",
                                     expected);
}

TEST_F(SerializedKeyInPlaceTest, groupsAgainAfterEachRunOfACall) {
    Rows expected;
    for (const size_t run : {size_t {1}, size_t {2}}) {
        Rows runRows;
        keyRows(KEY_COUNT, [run](size_t index) { return (index + run) % KEY_COUNT; }, 2, runRows);

        for (Row& row : runRows) {
            row.insert(row.begin(), std::to_string(run));
            expected.push_back(row);
        }
    }

    expectRowsInOrderInEveryChunking("UNWIND [1, 2] AS r CALL (r) { UNWIND range(0, 299) AS i WITH (i + r) % 150 AS k "
                                     "WITH k, " + textOf("k") + " AS s, count(*) AS c RETURN k, size(s) AS n, c } "
                                     "RETURN r, k, n, c",
                                     expected);
}

TEST(SerializedKeyInPlaceUnitTest, commitsThePartOfAReservationItKeeps) {
    StringBuffer strings;

    const std::span<char> first = strings.reserve(10);
    std::ranges::copy(std::string_view {"abcd"}, first.data());
    const std::string_view kept = strings.commit(4);

    EXPECT_EQ(kept, "abcd");
    EXPECT_EQ(kept.data(), first.data());
    EXPECT_EQ(strings.reserve(10).data(), first.data() + 4);
}

TEST(SerializedKeyInPlaceUnitTest, leavesTheArenaAsItWasForAKeyItDoesNotKeep) {
    StringBuffer arena;
    NLSerializedKey written(&arena);
    std::vector<std::string_view> keptKeys;

    keepKeys(written, {"first"}, keptKeys);

    written.clear();
    written.append(std::string(10000, 'r'));
    written.clear();
    written.append(std::string_view {"first"});

    keepKeys(written, {"second"}, keptKeys);

    expectKeptKeys({"first", "second"}, keptKeys);
}

TEST(SerializedKeyInPlaceUnitTest, writesAKeyAfterTheLastOneItKept) {
    StringBuffer arena;
    NLSerializedKey written(&arena);
    std::vector<std::string_view> keptKeys;

    keepKeys(written, {"first"}, keptKeys);

    written.clear();
    written.append(std::string_view {"first"});
    written.clear();

    keepKeys(written, {"second"}, keptKeys);

    expectKeptKeys({"first", "second"}, keptKeys);
    EXPECT_EQ(keptKeys[1].data(), keptKeys[0].data() + keptKeys[0].size());
}

TEST(SerializedKeyInPlaceUnitTest, keepsTheKeysThatMovedToAFreshChunk) {
    std::vector<std::string> keys;
    for (size_t index = 0; index < 40; index++) {
        keys.push_back(std::to_string(index) + std::string(100 * index, 'k'));
    }
    keys.push_back(std::string(3 * 1024 * 1024, 'b'));
    keys.push_back("after the largest");

    StringBuffer arena;
    NLSerializedKey written(&arena);
    std::vector<std::string_view> keptKeys;
    keepKeys(written, keys, keptKeys);

    expectKeptKeys(keys, keptKeys);
}

TEST(SerializedKeyInPlaceUnitTest, writesKeysAgainAfterTheArenaIsCleared) {
    const std::vector<std::string> before {std::string(3 * 1024 * 1024, 'a'), "small"};
    const std::vector<std::string> after {"small", std::string(5000, 'c'), std::string(3 * 1024 * 1024, 'a')};

    StringBuffer arena;
    NLSerializedKey written(&arena);
    std::vector<std::string_view> keptKeys;
    keepKeys(written, before, keptKeys);

    written.clear();
    written.append(std::string(2 * 1024 * 1024, 'u'));

    arena.clear();
    written.abandon();
    keptKeys.clear();
    keepKeys(written, after, keptKeys);

    expectKeptKeys(after, keptKeys);
}

TEST(SerializedKeyInPlaceUnitTest, keepsAnEmptyKey) {
    StringBuffer arena;
    NLSerializedKey written(&arena);

    EXPECT_TRUE(written.keep().empty());
}
