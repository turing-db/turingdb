#include <gtest/gtest.h>

#include <stddef.h>

#include <array>
#include <string>
#include <string_view>

#include "QueryInterpreterV3.h"
#include "QueryStatus.h"

#include "IRTestRows.h"
#include "StringRowSink.h"
#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// A list holding one value for every row is still one list after an op that filters,
// repeats, reorders or groups the rows: looking each row's value up in it builds one
// membership table. The rows are those of the same query over the list written in place.
class ConstantCarriedPastRowOpsTest : public WriteQueryTest {
protected:
    static constexpr std::array<size_t, 3> CHUNK_SIZES {1, 7, 65536};

    // @param query with LIST replaced by a list computed once by an op that may raise, against
    // the same query over the literal list
    void expectOneKeptList(std::string_view query) {
        expectOneList(withList(query, "range(1, toInteger('3'))"), withList(query, "[1, 2, 3]"));
    }

    void expectOneList(const std::string& query, const std::string& literalQuery) {
        expectOneMembershipTable(query);

        for (const size_t chunkSize : CHUNK_SIZES) {
            _interpreter->setChunkSize(chunkSize);

            Rows expected;
            collectRows(literalQuery, expected);
            expectRows(query, expected);
        }
    }

    void expectOneMembershipTable(const std::string& query) {
        StringRowSink sink;
        const QueryStatus status = runQuery("EXPLAIN (nl) " + query, &sink);
        ASSERT_TRUE(status.isOk()) << "query: " << query << "\nerror: " << status.getError();

        std::string_view program;
        for (const StringRowSink::Row& row : sink.getRows()) {
            if (row.front() == "nl") {
                program = row.back();
            }
        }

        EXPECT_NE(program.find("nl.membership_table"), std::string_view::npos) << query << "\n" << program;
        EXPECT_NE(program.find("nl.in_table"), std::string_view::npos) << query << "\n" << program;
        EXPECT_EQ(program.find("nl.in "), std::string_view::npos) << query << "\n" << program;
    }

    void collectRows(const std::string& query, Rows& rows) {
        RowSink sink;
        const QueryStatus status = runQuery(query, &sink);
        ASSERT_TRUE(status.isOk()) << "query: " << query << "\nerror: " << status.getError();

        sink.sortedRows(rows);
    }

    static std::string withList(std::string_view query, std::string_view list) {
        std::string text(query);
        text.replace(text.find("LIST"), 4, list);

        return text;
    }
};

TEST_F(ConstantCarriedPastRowOpsTest, looksUpEachRowInAKeptListWhereItIsComputed) {
    expectOneKeptList("UNWIND range(1, 5) AS i WITH i, LIST AS l RETURN i, i IN l");
}

TEST_F(ConstantCarriedPastRowOpsTest, looksUpEachRowInAKeptListAfterAFilter) {
    expectOneKeptList("UNWIND range(1, 5) AS i WITH i, LIST AS l WHERE i > 1 RETURN i, i IN l");
}

TEST_F(ConstantCarriedPastRowOpsTest, looksUpEachRowInAKeptListAfterALimit) {
    expectOneKeptList("UNWIND range(1, 5) AS i WITH i, LIST AS l WITH i, l LIMIT 3 RETURN i, i IN l");
}

TEST_F(ConstantCarriedPastRowOpsTest, looksUpEachRowInAKeptListAfterASkip) {
    expectOneKeptList("UNWIND range(1, 5) AS i WITH i, LIST AS l WITH i, l SKIP 2 RETURN i, i IN l");
}

TEST_F(ConstantCarriedPastRowOpsTest, looksUpEachRowInAKeptListAfterAnOrderBy) {
    expectOneKeptList("UNWIND range(1, 5) AS i WITH i, LIST AS l WITH i, l ORDER BY i DESC RETURN i, i IN l");
}

TEST_F(ConstantCarriedPastRowOpsTest, looksUpEachRowInAKeptListAfterADistinct) {
    expectOneKeptList("UNWIND [1, 2, 2, 5] AS i WITH i, LIST AS l WITH DISTINCT i, l RETURN i, i IN l");
}

TEST_F(ConstantCarriedPastRowOpsTest, looksUpEachRowInAKeptListAfterAnUnwind) {
    expectOneKeptList("UNWIND range(1, 5) AS i WITH i, LIST AS l UNWIND [10, 20] AS j RETURN i, j, i IN l");
}

TEST_F(ConstantCarriedPastRowOpsTest, looksUpEachRowInAKeptListAfterAGrouping) {
    expectOneKeptList("UNWIND range(1, 5) AS i WITH i, LIST AS l WITH l, collect(i) AS values UNWIND values AS i RETURN i, i IN l");
}

TEST_F(ConstantCarriedPastRowOpsTest, looksUpEachRowInAKeptListAfterACall) {
    expectOneKeptList("UNWIND range(1, 5) AS i WITH i, LIST AS l CALL (i) { RETURN i * 2 AS twice } RETURN i, twice, i IN l");
}

TEST_F(ConstantCarriedPastRowOpsTest, looksUpEachRowInAKeptListAfterAnExists) {
    expectOneKeptList("UNWIND range(1, 5) AS i WITH i, LIST AS l WHERE EXISTS { MATCH (n:Person) WHERE id(n) = i } RETURN i, i IN l");
}

TEST_F(ConstantCarriedPastRowOpsTest, looksUpEachRowInAKeptListAfterAHop) {
    expectOneKeptList("MATCH (n:Person) WITH n, LIST AS l MATCH (n)-->(m) RETURN n.name, m.name, id(m) IN l");
}

TEST_F(ConstantCarriedPastRowOpsTest, looksUpEachRowInAKeptListAfterAnOptionalMatch) {
    expectOneKeptList("MATCH (n:Person) WITH n, LIST AS l OPTIONAL MATCH (n)-->(m:Person) RETURN n.name, m.name, id(n) IN l");
}

TEST_F(ConstantCarriedPastRowOpsTest, looksUpEachRowInAKeptListAfterACrossProduct) {
    expectOneKeptList("MATCH (n:Person) WITH n, LIST AS l MATCH (m:Interest) RETURN n.name, m.name, id(m) IN l");
}

TEST_F(ConstantCarriedPastRowOpsTest, looksUpEachRowInAListPublishedAloneAfterAnUnwind) {
    expectOneList("UNWIND range(1, 5) AS i WITH [1, 2, 3] AS l UNWIND range(1, 4) AS j RETURN j, j IN l",
                  "UNWIND range(1, 5) AS i WITH i UNWIND range(1, 4) AS j RETURN j, j IN [1, 2, 3]");
}

TEST_F(ConstantCarriedPastRowOpsTest, looksUpEachRowInAListPublishedAloneAfterAFilter) {
    expectOneList("UNWIND range(1, 5) AS i WITH [1, 2, 3] AS l WHERE size(l) > 2 UNWIND range(1, 4) AS j RETURN j, j IN l",
                  "UNWIND range(1, 5) AS i WITH i UNWIND range(1, 4) AS j RETURN j, j IN [1, 2, 3]");
}

TEST_F(ConstantCarriedPastRowOpsTest, looksUpEachRowInAListPublishedAloneAfterACrossProduct) {
    expectOneList("MATCH (p:Person) WITH [32, 33] AS l MATCH (q:Person) WHERE q.age IN l RETURN q.name",
                  "MATCH (p:Person) WITH p MATCH (q:Person) WHERE q.age IN [32, 33] RETURN q.name");
}

TEST_F(ConstantCarriedPastRowOpsTest, looksUpEachRowInAListKeptFromAKeptBound) {
    expectOneList("UNWIND range(1, 5) AS i WITH i, range(range(1, toInteger('3'))[0], 3) AS l WHERE i > 1 RETURN i, i IN l",
                  "UNWIND range(1, 5) AS i WITH i WHERE i > 1 RETURN i, i IN [1, 2, 3]");
}

TEST_F(ConstantCarriedPastRowOpsTest, looksUpEachRowInAListKeptFromTheSizeOfAKeptList) {
    expectOneList("UNWIND range(1, 5) AS i WITH i, range(1, 3, size(range(1, toInteger('1')))) AS l WHERE i > 1 RETURN i, i IN l",
                  "UNWIND range(1, 5) AS i WITH i WHERE i > 1 RETURN i, i IN [1, 2, 3]");
}

TEST_F(ConstantCarriedPastRowOpsTest, looksUpEachRowInAKeptListInsideACallRunOncePerRow) {
    expectOneKeptList("UNWIND range(1, 5) AS i CALL (i) { UNWIND range(1, 4) AS j WITH i, j, LIST AS l WHERE j > i - 2 "
                      "RETURN j, j IN l AS found LIMIT 2 } RETURN i, j, found");
}
