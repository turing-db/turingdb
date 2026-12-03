#include <gtest/gtest.h>

#include <stddef.h>

#include <string>

#include "QueryInterpreterV3.h"

#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// A body lowered over a set of rows does the work of an op reading constants alone once per
// row it takes: never for a row it does not take, and not once for them all
class CarriedBodyConstantWorkTest : public WriteQueryTest {
protected:
    template <typename Check>
    void atEveryChunkSize(Check check) {
        for (const size_t chunkSize : {1, 7, 65536}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(chunkSize);

            check(std::to_string(chunkSize));
        }
    }
};

// The body of the outer CALL counts, so it runs once per person and the person is one value
// for the rows of the inner WHEN
TEST_F(CarriedBodyConstantWorkTest, writesNothingInABranchNoRowTakes) {
    atEveryChunkSize([this](const std::string& size) {
        expectWriteRows("MATCH (h:Person {name: 'Remy'}) "
                        "CALL (h) { "
                        "UNWIND [1, 2, 3] AS item "
                        "CALL (item, h) { WHEN item > 5 THEN { SET h.big" + size + " = true } } "
                        "RETURN count(*) AS n "
                        "} "
                        "RETURN n",
                        {{"3"}});

        expectRows("MATCH (h:Person {name: 'Remy'}) RETURN h.big" + size + " IS NULL", {{"true"}});

        expectWriteRows("MATCH (h:Person {name: 'Remy'}) "
                        "CALL (h) { "
                        "UNWIND [1, 2, 3] AS item "
                        "CALL (item, h) { WHEN item > 5 THEN { DETACH DELETE h } } "
                        "RETURN count(*) AS n "
                        "} "
                        "RETURN n",
                        {{"3"}});

        expectRows("MATCH (h:Person {name: 'Remy'}) RETURN count(h)", {{"1"}});
    });
}

TEST_F(CarriedBodyConstantWorkTest, writesOncePerRowABranchTakes) {
    atEveryChunkSize([this](const std::string& size) {
        expectWriteRows("MATCH (h:Person {name: 'Adam'}) "
                        "CALL (h) { "
                        "UNWIND [1, 2, 3] AS item "
                        "CALL (item, h) { "
                        "WHEN item >= 2 THEN { CREATE (h)-[:SELF" + size + "]->(h) } "
                        "ELSE { CREATE (h)-[:OTHER" + size + "]->(h) } "
                        "} "
                        "RETURN count(*) AS n "
                        "} "
                        "RETURN n",
                        {{"3"}});

        expectRows("MATCH (h:Person {name: 'Adam'})-[s:SELF" + size + "]->(h) RETURN count(s)", {{"2"}});
        expectRows("MATCH (h:Person {name: 'Adam'})-[s:OTHER" + size + "]->(h) RETURN count(s)", {{"1"}});
    });
}

TEST_F(CarriedBodyConstantWorkTest, writesNothingInABranchOfANextSegmentNoRowTakes) {
    atEveryChunkSize([this](const std::string& size) {
        expectWriteRows("MATCH (h:Person {name: 'Luc'}) "
                        "CALL (h) { "
                        "UNWIND [1, 2, 3] AS item RETURN item "
                        "NEXT "
                        "WHEN item > 5 THEN { SET h.viaNext" + size + " = true RETURN 1 AS t } ELSE { RETURN 0 AS t } "
                        "} "
                        "RETURN sum(t) AS taken, count(*) AS n",
                        {{"0", "3"}});

        expectRows("MATCH (h:Person {name: 'Luc'}) RETURN h.viaNext" + size + " IS NULL", {{"true"}});
    });
}

// The list is one value for every row, and each row a branch takes still folds it. Only Remy
// and Adam have an age, 32 for both
TEST_F(CarriedBodyConstantWorkTest, foldsAConstantListOncePerRowABranchTakes) {
    atEveryChunkSize([this](const std::string&) {
        expectRows("MATCH (p:Person) RETURN p "
                   "NEXT "
                   "WHEN p.age > 1 THEN { RETURN reduce(s = p.age, x IN [1, 2, 3] | s + x) AS r } "
                   "ELSE { RETURN -1 AS r }",
                   {{"38"}, {"38"}, {"-1"}, {"-1"}, {"-1"}, {"-1"}, {"-1"}, {"-1"}});

        expectRows("MATCH (p:Person) "
                   "CALL (p) { "
                   "WHEN p.isFrench THEN { RETURN CASE WHEN size([1, 2]) = 2 THEN 'two' ELSE 'other' END AS c } "
                   "ELSE { RETURN coalesce(null, 'none') AS c } "
                   "} "
                   "RETURN c, count(*)",
                   {{"two", "4"}, {"none", "4"}});
    });
}

// A body carrying its scope, in a body run once per person: the person is one value for the
// rows the inner body is handed, and the inner body writes once per row
TEST_F(CarriedBodyConstantWorkTest, writesOncePerRowOfABodyCarryingItsScope) {
    atEveryChunkSize([this](const std::string& size) {
        expectWriteRows("MATCH (c:Person {name: 'Maxime'}) "
                        "CALL (c) { "
                        "UNWIND [1, 2, 3] AS u "
                        "CALL (u, c) { CREATE (c)-[:PER_ROW" + size + "]->(c) } "
                        "RETURN count(*) AS n "
                        "} "
                        "RETURN n",
                        {{"3"}});

        expectRows("MATCH (c:Person {name: 'Maxime'})-[s:PER_ROW" + size + "]->(c) RETURN count(s)", {{"3"}});

        expectWriteRows("MATCH (c:Person {name: 'Maxime'}) "
                        "CALL (c) { "
                        "UNWIND [] AS u "
                        "CALL (u, c) { SET c.unwound" + size + " = 111 } "
                        "RETURN count(*) AS n "
                        "} "
                        "RETURN n",
                        {{"0"}});

        expectRows("MATCH (c:Person {name: 'Maxime'}) RETURN c.unwound" + size + " IS NULL", {{"true"}});
    });
}

// The filter leaves no row of the 3 the body is handed, and 2 of them the second time
TEST_F(CarriedBodyConstantWorkTest, writesOncePerRowAFilterOfTheBodyKeeps) {
    atEveryChunkSize([this](const std::string& size) {
        expectWriteRows("MATCH (c:Person {name: 'Suhas'}) "
                        "CALL (c) { "
                        "UNWIND [1, 2, 3] AS u "
                        "CALL (u, c) { WITH u WHERE u > 5 SET c.filtered" + size + " = true } "
                        "RETURN count(*) AS n "
                        "} "
                        "RETURN n",
                        {{"3"}});

        expectRows("MATCH (c:Person {name: 'Suhas'}) RETURN c.filtered" + size + " IS NULL", {{"true"}});

        expectWriteRows("MATCH (c:Person {name: 'Suhas'}) "
                        "CALL (c) { "
                        "UNWIND [1, 2, 3] AS u "
                        "CALL (u, c) { WHEN u > 0 THEN { WITH u WHERE u > 1 CREATE (c)-[:KEPT" + size + "]->(c) } } "
                        "RETURN count(*) AS n "
                        "} "
                        "RETURN n",
                        {{"3"}});

        expectRows("MATCH (c:Person {name: 'Suhas'})-[k:KEPT" + size + "]->(c) RETURN count(k)", {{"2"}});
    });
}
