#include <gtest/gtest.h>

#include <stddef.h>

#include <algorithm>
#include <string>
#include <string_view>
#include <vector>

#include "IRListSettings.h"
#include "IRRecordSettings.h"

#include "CallV3Test.h"
#include "StringRowSink.h"

using namespace db;
using namespace turing::test;

namespace {

// Per person, a list a '+' joins and one it does not
constexpr std::string_view JOINED = "MATCH (n:Person) WITH n, [n.name] + [n.age] AS l, [n.name] AS plain ";

}

// A list joined by handle is carried by the ops that move rows - a filter, a sort, a limit, a
// WHEN, a row buffer, a record - and laid out where it is read. Each query answers alike with
// every '+' joined by handle and with every '+' copied, at chunk sizes that keep rows across
// steps.
class ListHandleCarriersTest : public CallV3Test {
protected:
    ~ListHandleCarriersTest() override {
        IRListSettings::setJoinsEveryList(_joinsEveryList);
    }

    void runWith(bool joinsEveryList, size_t chunkSize, std::string_view query, std::vector<StringRowSink::Row>& rows) {
        IRListSettings::setJoinsEveryList(joinsEveryList);
        setChunkSize(chunkSize);

        StringRowSink sink;
        runQuery(query, sink);
        rows = sink.getRows();
    }

    void expectAlike(std::string_view read) {
        std::string query(JOINED);
        query += read;

        expectQueryAlike(query);
    }

    // The lowered program of @param query with every '+' of two lists joined by handle
    void planOf(std::string_view query, std::string& plan) {
        std::vector<StringRowSink::Row> rows;
        runWith(true, 65536, "EXPLAIN (nl) " + std::string(query), rows);
        ASSERT_EQ(rows.size(), 1u) << query;

        plan = rows.front().back();
    }

    // Whether a line of @param plan holds an op named @param opName over list handles
    static bool carriesHandles(const std::string& plan, std::string_view opName) {
        size_t lineStart = 0;
        while (lineStart < plan.size()) {
            const size_t lineEnd = std::min(plan.find('\n', lineStart), plan.size());
            const std::string_view line(plan.data() + lineStart, lineEnd - lineStart);

            if (line.find(opName) != std::string_view::npos && line.find("list_ref") != std::string_view::npos) {
                return true;
            }

            lineStart = lineEnd + 1;
        }

        return false;
    }

    void expectCarriedBy(std::string_view read, std::string_view opName) {
        std::string query(JOINED);
        query += read;

        std::string plan;
        planOf(query, plan);
        EXPECT_TRUE(carriesHandles(plan, opName)) << query << "\n" << plan;
    }

    void expectQueryAlike(std::string_view query) {
        std::string plan;
        planOf(query, plan);
        EXPECT_NE(plan.find("nl.join_lists"), std::string::npos) << query << "\n" << plan;

        for (const size_t chunkSize : {size_t {1}, size_t {7}, size_t {65536}}) {
            std::vector<StringRowSink::Row> joined;
            std::vector<StringRowSink::Row> copied;
            runWith(true, chunkSize, query, joined);
            runWith(false, chunkSize, query, copied);

            EXPECT_FALSE(copied.empty()) << query;
            EXPECT_EQ(joined, copied) << query << "\nat chunk size " << chunkSize;
        }
    }

    const bool _joinsEveryList {IRListSettings::joinsEveryList()};
};

TEST_F(ListHandleCarriersTest, isCarriedByAFilterASortAndALimit) {
    expectAlike("WHERE n.age > 20 RETURN n.name, l ORDER BY n.name");
    expectAlike("RETURN l, n.name ORDER BY n.name");
    expectAlike("RETURN n.name, l ORDER BY n.name LIMIT 3");
    expectAlike("RETURN n.name, l ORDER BY n.name SKIP 2");
    expectAlike("WITH n, l, plain ORDER BY n.name LIMIT 4 RETURN n.name, l + plain");

    expectCarriedBy("WHERE n.age > 20 RETURN n.name, l ORDER BY n.name", "nl.filter");
    expectCarriedBy("RETURN l, n.name ORDER BY n.name", "nl.sort_collect");
}

TEST_F(ListHandleCarriersTest, isLaidOutWhereItIsAKey) {
    expectAlike("RETURN DISTINCT l[1..] AS ages ORDER BY ages[0]");
    expectAlike("RETURN l, count(*) ORDER BY l[0]");
    expectAlike("RETURN n.name, l ORDER BY l[0], n.name");
    expectAlike("RETURN n.name, l = plain + [n.age], l IN [plain, l] ORDER BY n.name");
}

TEST_F(ListHandleCarriersTest, mergesWithAPlainListInAWhen) {
    expectAlike("RETURN n, l, plain NEXT WHEN n.age > 25 THEN { MATCH (n)-[:INTERESTED_IN]->(i) RETURN n.name AS name, l + [i.name] AS m } "
                "ELSE { RETURN n.name AS name, plain AS m } NEXT RETURN name, m ORDER BY name, m[size(m) - 1]");
    expectAlike("RETURN n, l, plain NEXT WHEN n.age > 25 THEN { MATCH (n)-[:INTERESTED_IN]->(i) RETURN n.name AS name, l + [i.name] AS m } "
                "ELSE { RETURN n.name AS name, null AS m } NEXT RETURN name, m ORDER BY name, m[size(m) - 1]");
    expectAlike("RETURN n, l, plain NEXT WHEN n.age > 25 THEN { MATCH (n)-[:INTERESTED_IN]->(i) RETURN n.name AS name, l + [i.name] AS m } "
                "ELSE { RETURN n.name AS name, [n.age] AS m } NEXT RETURN name, m ORDER BY name, m[size(m) - 1]");

    expectAlike("RETURN n, l, plain NEXT WHEN n.age > 25 THEN { MATCH (n)-[:INTERESTED_IN]->(i) RETURN n.name AS name, l + [i.name] AS m } "
                "ELSE { RETURN n.name AS name, [n.name, n.age] AS m } NEXT RETURN name, m ORDER BY name, m[size(m) - 1]");

    expectCarriedBy("RETURN n, l, plain NEXT WHEN n.age > 25 THEN { MATCH (n)-[:INTERESTED_IN]->(i) RETURN n.name AS name, l + [i.name] AS m } "
                    "ELSE { RETURN n.name AS name, [n.name, n.age] AS m } NEXT RETURN name, m ORDER BY name, m[size(m) - 1]",
                    "nl.row_collect");
}

TEST_F(ListHandleCarriersTest, isLaidOutByAUnion) {
    expectQueryAlike("MATCH (n:Person) RETURN [n.name] + [n.age] AS m UNION MATCH (n:Person) RETURN [n.name] AS m");
    expectQueryAlike("MATCH (n:Person) RETURN [n.name] + [n.age] AS m UNION ALL MATCH (n:Person) RETURN [n.name] + [n.age, 1] AS m");
}

TEST_F(ListHandleCarriersTest, isCollectedAndWalkedAsTheListItNames) {
    expectAlike("WITH collect(l) AS lists UNWIND lists AS m RETURN m ORDER BY m[0]");
    expectAlike("UNWIND l + plain AS x RETURN n.name, x ORDER BY n.name, toString(x)");
    expectAlike("RETURN n.name, [x IN l + plain WHERE x IS NOT NULL | toString(x)], (l + plain)[1..], reduce(s = '', x IN l | s + toString(x)) ORDER BY n.name");
    expectAlike("RETURN n.name, [x IN [1, 2] | l + [x]] ORDER BY n.name");
}

TEST_F(ListHandleCarriersTest, isKeptInARecordAndReadBack) {
    expectAlike("WITH collect({name: n.name, list: l}) AS rows UNWIND rows AS row RETURN row.name, row.list + [0], size(row.list) ORDER BY row.name");
    expectAlike("WITH {name: n.name, list: l} AS row RETURN row.name, row, row.list ORDER BY row.name");
    expectAlike("RETURN n.name, {list: l + plain}, [l, plain] ORDER BY n.name");
    expectAlike("WITH n ORDER BY n.name WITH collect({name: n.name}) AS rows RETURN rows + rows[..1], [1] + rows, rows + [{name: 'x'}]");

    if (IRRecordSettings::keepsCollectedRecords()) {
        expectCarriedBy("WITH collect({name: n.name, list: l}) AS rows UNWIND rows AS row RETURN row.name, row.list + [0] ORDER BY row.name", "nl.keep_records");
    }
}

TEST_F(ListHandleCarriersTest, isWrittenLaidOut) {
    IRListSettings::setJoinsEveryList(true);
    runWrite("MATCH (n:Person) WHERE n.name = 'Adam' SET n.carried = [n.name] + [n.age] + [n.name]");

    IRListSettings::setJoinsEveryList(false);
    StringRowSink sink;
    runQuery("MATCH (n:Person) WHERE n.name = 'Adam' RETURN n.carried, size(n.carried)", sink);

    ASSERT_EQ(sink.getRows().size(), 1u);
    EXPECT_EQ(sink.getRows().front().back(), "3");
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
