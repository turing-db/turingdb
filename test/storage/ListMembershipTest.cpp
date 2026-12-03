#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "ID.h"
#include "columns/BinaryPredicates.h"
#include "columns/ListMembership.h"
#include "list/ListBuffer.h"
#include "list/ListView.h"
#include "metadata/PropertyNull.h"
#include "metadata/PropertyType.h"

#include "AllocationCounter.h"

using namespace db;
using namespace turing::test;

namespace {

using Element = ListBuffer<>::ListItemVariant;

// The table of a list answers IN as a scan of the list does, in one array however many
// elements the list holds
class ListMembershipTest : public testing::Test {
protected:
    ListView store(const std::vector<Element>& elements) {
        return _lists.insert(elements);
    }

    template <typename T>
    static std::optional<CustomBool> scanned(const T& value, ListView list) {
        return In {}(value, list);
    }

    template <typename T>
    void expectScannedAnswer(const ListMembership& membership, ListView list, const T& value) {
        EXPECT_EQ(membership.find(value), scanned(value, list));
    }

    ListBuffer<> _lists;
};

}

TEST_F(ListMembershipTest, holdsTheElementsInOneArray) {
    std::vector<Element> elements;
    for (int64_t value = 0; value < 128; value++) {
        elements.emplace_back(value);
    }

    const ListView list = store(elements);

    ListMembership membership;

    const AllocationCounter allocations;
    membership.build(list);

    EXPECT_EQ(allocations.getCount(), 1u);
}

TEST_F(ListMembershipTest, findsIntegersAsAScanDoes) {
    for (const size_t size : {9, 12, 16, 33, 64, 128, 1000, 5000}) {
        SCOPED_TRACE(size);

        std::vector<Element> elements;
        for (size_t position = 0; position < size; position++) {
            elements.emplace_back(static_cast<int64_t>(3 * position));
        }

        const ListView list = store(elements);

        ListMembership membership;
        membership.build(list);
        ASSERT_TRUE(membership.isOf(list));

        for (int64_t value = -3; value < static_cast<int64_t>(3 * size) + 3; value++) {
            expectScannedAnswer(membership, list, value);
            expectScannedAnswer(membership, list, static_cast<double>(value));
            expectScannedAnswer(membership, list, static_cast<double>(value) + 0.5);
        }

        expectScannedAnswer(membership, list, uint64_t {6});
        expectScannedAnswer(membership, list, uint64_t {7});
    }
}

TEST_F(ListMembershipTest, findsStringsAsAScanDoes) {
    for (const size_t size : {9, 12, 16, 33, 64, 128, 1000}) {
        SCOPED_TRACE(size);

        std::vector<std::string> texts;
        for (size_t position = 0; position < size; position++) {
            texts.push_back(std::string(position % 23, 'x') + std::to_string(position));
        }

        std::vector<Element> elements;
        for (const std::string& text : texts) {
            elements.emplace_back(std::string_view {text});
        }

        const ListView list = store(elements);

        ListMembership membership;
        membership.build(list);

        for (const std::string& text : texts) {
            expectScannedAnswer(membership, list, std::string_view {text});

            const std::string absent = text + "!";
            expectScannedAnswer(membership, list, std::string_view {absent});
        }

        expectScannedAnswer(membership, list, std::string_view {});
    }
}

// An ID is found in an ID element and in an integer element of its value, not in a double
TEST_F(ListMembershipTest, findsAnIDBehindADoubleEqualToIt) {
    const ListView list = store({Element {1.0}, Element {int64_t {1}}, Element {2.0}, Element {uint64_t {2}},
                                 Element {3.0}, Element {NodeID {4}}, Element {5.0}, Element {EdgeID {6}},
                                 Element {7.0}, Element {8.0}});

    ListMembership membership;
    membership.build(list);

    for (uint64_t id = 0; id < 10; id++) {
        expectScannedAnswer(membership, list, NodeID {id});
        expectScannedAnswer(membership, list, EdgeID {id});
        expectScannedAnswer(membership, list, static_cast<int64_t>(id));
        expectScannedAnswer(membership, list, static_cast<double>(id));
    }

    EXPECT_EQ(membership.find(NodeID {1}), std::optional<CustomBool> {CustomBool {true}});
    EXPECT_EQ(membership.find(NodeID {3}), std::optional<CustomBool> {CustomBool {false}});
}

TEST_F(ListMembershipTest, answersNullForAValueMissingBesideANull) {
    const ListView list = store({Element {int64_t {1}}, Element {PropertyNull {}}, Element {std::string_view {"a"}},
                                 Element {2.5}, Element {CustomBool {true}}, Element {int64_t {6}},
                                 Element {int64_t {7}}, Element {int64_t {8}}, Element {int64_t {9}}, Element {int64_t {10}}});

    ListMembership membership;
    membership.build(list);

    expectScannedAnswer(membership, list, int64_t {1});
    expectScannedAnswer(membership, list, int64_t {2});
    expectScannedAnswer(membership, list, 2.5);
    expectScannedAnswer(membership, list, std::string_view {"a"});
    expectScannedAnswer(membership, list, std::string_view {"b"});
    expectScannedAnswer(membership, list, CustomBool {true});
    expectScannedAnswer(membership, list, CustomBool {false});

    EXPECT_EQ(membership.find(int64_t {2}), std::nullopt);
}

TEST_F(ListMembershipTest, holdsZeroOfEitherSignAsOneValue) {
    const ListView list = store({Element {-0.0}, Element {1.5}, Element {2.5}, Element {3.5}, Element {4.5},
                                 Element {5.5}, Element {6.5}, Element {7.5}, Element {8.5}});

    ListMembership membership;
    membership.build(list);

    expectScannedAnswer(membership, list, 0.0);
    expectScannedAnswer(membership, list, -0.0);
    expectScannedAnswer(membership, list, int64_t {0});
}
