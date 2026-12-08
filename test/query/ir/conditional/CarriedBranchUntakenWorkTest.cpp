#include <gtest/gtest.h>

#include <stddef.h>

#include <string>

#include "QueryInterpreterV3.h"

#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

class CarriedBranchUntakenWorkTest : public WriteQueryTest {
protected:
    // Runs @param scenario once per chunk size, each over a (:Hub<s> {items: [1, 2, 3], keep: 1})
    // and the walkers A, B and C of age 1, 2 and 3 and D of no age, labelled Walker<s>
    template <typename Scenario>
    void atEveryChunkSize(Scenario scenario) {
        for (const size_t chunkSize : {1, 7, 65'536}) {
            SCOPED_TRACE(chunkSize);

            const std::string s = std::to_string(_fixtureCount++);

            _interpreter->setChunkSize(65'536);
            applyWrite("CREATE (:Hub" + s + " {items: [1, 2, 3], keep: 1}), "
                       "(:Walker" + s + " {name: 'A', age: 1}), (:Walker" + s + " {name: 'B', age: 2}), "
                       "(:Walker" + s + " {name: 'C', age: 3}), (:Walker" + s + " {name: 'D'})");

            _interpreter->setChunkSize(chunkSize);
            scenario(s);
        }

        _interpreter->setChunkSize(65'536);
    }

    // The WHEN @param when over the 3 items of the hub, in a body run once for the hub
    void overTheItemsOfTheHub(const std::string& s, const std::string& when) {
        expectWriteRows("MATCH (h:Hub" + s + ") "
                        "CALL (h) { UNWIND h.items AS item CALL (item, h) { " + when + " } RETURN count(*) AS n } "
                        "RETURN n",
                        {{"3"}});
    }

    size_t _fixtureCount {0};
};

TEST_F(CarriedBranchUntakenWorkTest, removesAndMergesNothingInABranchNoRowTakes) {
    atEveryChunkSize([this](const std::string& s) {
        overTheItemsOfTheHub(s, "WHEN item > 5 THEN { REMOVE h.keep }");
        overTheItemsOfTheHub(s, "WHEN item > 5 THEN { SET h += {big: true} }");
        overTheItemsOfTheHub(s, "WHEN item > 5 THEN { CALL (h) { SET h.nested = true } }");

        expectRows("MATCH (h:Hub" + s + ") RETURN h.keep, h.big, h.nested", {{"1", "null", "null"}});
    });
}

TEST_F(CarriedBranchUntakenWorkTest, writesNothingInAnElseOrALaterBranchNoRowTakes) {
    atEveryChunkSize([this](const std::string& s) {
        overTheItemsOfTheHub(s, "WHEN item < 5 THEN { SET h.viaThen = true } ELSE { SET h.viaElse = true }");
        overTheItemsOfTheHub(s, "WHEN item < 5 THEN { SET h.first = true } WHEN item > 100 THEN { SET h.second = true }");

        expectRows("MATCH (h:Hub" + s + ") RETURN h.viaThen, h.viaElse, h.first, h.second", {{"true", "null", "true", "null"}});
    });
}

TEST_F(CarriedBranchUntakenWorkTest, returnsNoRowOfABranchNoRowTakes) {
    atEveryChunkSize([this](const std::string& s) {
        expectRows("MATCH (p:Walker" + s + ") RETURN p "
                   "NEXT WHEN p.age > 100 THEN { RETURN reduce(total = p.age, x IN [1, 2, 3] | total + x) AS r } ELSE { RETURN -1 AS r }",
                   {{"-1"}, {"-1"}, {"-1"}, {"-1"}});

        expectRows("MATCH (p:Walker" + s + ") RETURN p "
                   "NEXT WHEN p.age > 100 THEN { RETURN CASE WHEN 1 / (2 - 1) > 0 THEN 7 ELSE 2 END AS r } ELSE { RETURN 1 AS r }",
                   {{"1"}, {"1"}, {"1"}, {"1"}});

        expectRows("MATCH (p:Walker" + s + ") "
                   "CALL (p) { WHEN p.age > 100 THEN { RETURN CASE WHEN 1 / (2 - 1) > 0 THEN 7 ELSE 2 END AS r } ELSE { RETURN 1 AS r } } "
                   "RETURN p.name, r",
                   {{"A", "1"}, {"B", "1"}, {"C", "1"}, {"D", "1"}});
    });
}

TEST_F(CarriedBranchUntakenWorkTest, raisesNothingInABranchNoRowTakes) {
    atEveryChunkSize([this](const std::string& s) {
        expectRows("MATCH (p:Walker" + s + ") RETURN p "
                   "NEXT WHEN p.age > 100 THEN { RETURN coalesce(1 / 0, 2) AS r } ELSE { RETURN 1 AS r }",
                   {{"1"}, {"1"}, {"1"}, {"1"}});
    });
}

TEST_F(CarriedBranchUntakenWorkTest, computesOverConstantsBesideAColumnOfTheRowsItTakes) {
    atEveryChunkSize([this](const std::string& s) {
        const Rows folded = {{"A", "-1"}, {"B", "8"}, {"C", "9"}, {"D", "-1"}};

        expectRows("MATCH (p:Walker" + s + ") RETURN p "
                   "NEXT WHEN p.age > 1 THEN { RETURN p.name AS n, reduce(total = p.age, x IN [1, 2, 3] | total + x) AS r } "
                   "ELSE { RETURN p.name AS n, -1 AS r }",
                   folded);

        expectRows("MATCH (p:Walker" + s + ") "
                   "CALL (p) { WHEN p.age > 1 THEN { RETURN reduce(total = p.age, x IN [1, 2, 3] | total + x) AS r } ELSE { RETURN -1 AS r } } "
                   "RETURN p.name, r",
                   folded);

        expectRows("MATCH (p:Walker" + s + ") RETURN p "
                   "NEXT WHEN p.age > 1 THEN { RETURN p.name AS n, CASE WHEN size([1, 2]) > 0 THEN 100 * 2 / 8 ELSE 0 END AS r } "
                   "ELSE { RETURN p.name AS n, 0 AS r }",
                   {{"A", "0"}, {"B", "25"}, {"C", "25"}, {"D", "0"}});
    });
}

TEST_F(CarriedBranchUntakenWorkTest, writesWhatItComputesOverConstantsOncePerRowItTakes) {
    atEveryChunkSize([this](const std::string& s) {
        applyWrite("MATCH (p:Walker" + s + ") RETURN p "
                   "NEXT WHEN p.age > 1 THEN { SET p.x = reduce(total = p.age, x IN [1, 2, 3] | total + x) } ELSE { SET p.x = -1 }");

        expectRows("MATCH (p:Walker" + s + ") RETURN p.name, p.x", {{"A", "-1"}, {"B", "8"}, {"C", "9"}, {"D", "-1"}});

        applyWrite("MATCH (p:Walker" + s + ") RETURN p "
                   "NEXT WHEN p.age > 1 THEN { CREATE (:Sum" + s + " {v: reduce(total = p.age, x IN [1, 2, 3] | total + x)}) } "
                   "ELSE { CREATE (:Other" + s + ") }");

        expectRows("MATCH (n:Sum" + s + ") RETURN n.v", {{"8"}, {"9"}});
        expectRows("MATCH (n:Other" + s + ") RETURN count(n)", {{"2"}});
    });
}

TEST_F(CarriedBranchUntakenWorkTest, computesOverConstantsOncePerRowOfABodyCarryingItsScope) {
    atEveryChunkSize([this](const std::string& s) {
        expectRows("MATCH (p:Walker" + s + ") "
                   "CALL (p) { RETURN reduce(total = p.age, x IN [1, 2, 3] | total + x) AS r } "
                   "RETURN p.name, r",
                   {{"A", "7"}, {"B", "8"}, {"C", "9"}, {"D", "null"}});

        applyWrite("MATCH (p:Walker" + s + ") "
                   "CALL (p) { CREATE (:Fold" + s + " {v: reduce(total = p.age, x IN [1, 2, 3] | total + x)}) }");

        expectRows("MATCH (n:Fold" + s + ") RETURN n.v", {{"7"}, {"8"}, {"9"}, {"null"}});
    });
}
