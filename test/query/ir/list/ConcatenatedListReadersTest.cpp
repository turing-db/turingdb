#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <string>
#include <string_view>
#include <vector>

#include "IRListSettings.h"

#include "CallV3Test.h"
#include "StringRowSink.h"

using namespace db;
using namespace turing::test;

namespace {

// A list of five elements a '+' builds per person, two of them from the person's properties:
// her name, her age, whether she is French, 1 and 2
constexpr std::string_view BUILT = "MATCH (n:Person) WITH n, [n.name, n.age] + [n.isFrench] + [1, 2] AS l ";

}

// Every reader of a list, on a list a '+' built as a join of list handles and on the same list
// built as a copy of its two operands: the two answer alike.
class ConcatenatedListReadersTest : public CallV3Test {
protected:
    ~ConcatenatedListReadersTest() override {
        IRListSettings::setJoinsEveryList(_joinsEveryList);
    }

    void runWith(bool joinsEveryList, std::string_view query, std::vector<StringRowSink::Row>& rows) {
        IRListSettings::setJoinsEveryList(joinsEveryList);

        StringRowSink sink;
        runQuery(query, sink);
        rows = sink.getRows();
    }

    void expectTheRowsOfACopy(std::string_view read) {
        std::string query(BUILT);
        query += read;

        std::vector<StringRowSink::Row> joined;
        std::vector<StringRowSink::Row> copied;
        runWith(true, query, joined);
        runWith(false, query, copied);

        EXPECT_FALSE(copied.empty()) << query;
        EXPECT_EQ(joined, copied) << query;
    }

    const bool _joinsEveryList {IRListSettings::joinsEveryList()};
};

TEST_F(ConcatenatedListReadersTest, returnsTheList) {
    expectTheRowsOfACopy("RETURN n.name, l ORDER BY n.name");
    expectTheRowsOfACopy("RETURN n.name, l + [3] + l ORDER BY n.name");
    expectTheRowsOfACopy("RETURN n.name, [l, l + [0]], {list: l} ORDER BY n.name");
}

TEST_F(ConcatenatedListReadersTest, readsItsSizeAndItsElements) {
    expectTheRowsOfACopy("RETURN n.name, size(l), l[0], l[4], l[-1], l[7] ORDER BY n.name");
    expectTheRowsOfACopy("RETURN n.name, head(l), last(l), tail(l), reverse(l) ORDER BY n.name");
    expectTheRowsOfACopy("RETURN n.name, l[1..3], l[..2], l[3..], l[-2..] ORDER BY n.name");
}

TEST_F(ConcatenatedListReadersTest, testsMembershipAndEquality) {
    expectTheRowsOfACopy("RETURN n.name, 2 IN l, n.name IN l, 'nobody' IN l, null IN l ORDER BY n.name");
    expectTheRowsOfACopy("RETURN n.name, l = l, l = [n.name, n.age, n.isFrench, 1, 2], l = [1], l <> tail(l) ORDER BY n.name");
    expectTheRowsOfACopy("RETURN n.name, [1, 2] + [3] IN [[1, 2, 3], l] ORDER BY n.name");
}

TEST_F(ConcatenatedListReadersTest, runsABodyOverItsElements) {
    expectTheRowsOfACopy("RETURN n.name, [x IN l WHERE x IS NOT NULL | x] ORDER BY n.name");
    expectTheRowsOfACopy("RETURN n.name, any(x IN l WHERE x = 2), all(x IN l WHERE x IS NOT NULL), none(x IN l WHERE x = 7) ORDER BY n.name");
    expectTheRowsOfACopy("RETURN n.name, reduce(count = 0, x IN l | count + 1), reduce(all = [], x IN l | all + [x]) ORDER BY n.name");
}

TEST_F(ConcatenatedListReadersTest, unwindsIt) {
    expectTheRowsOfACopy("UNWIND l AS x RETURN n.name, x ORDER BY n.name, toString(x)");
    expectTheRowsOfACopy("UNWIND l + l AS x WITH n, x WHERE x = 2 RETURN n.name, count(x) ORDER BY n.name");
}

TEST_F(ConcatenatedListReadersTest, keysOnIt) {
    expectTheRowsOfACopy("RETURN l, count(*) ORDER BY l[0]");
    expectTheRowsOfACopy("WITH DISTINCT l[3..] AS ends RETURN ends");
    expectTheRowsOfACopy("WITH n.isFrench AS french, collect(l) AS lists RETURN french, size(lists), lists[0][3] ORDER BY french");
    expectTheRowsOfACopy("RETURN n.name, l ORDER BY l[0] DESC, l");
}

TEST_F(ConcatenatedListReadersTest, keepsItPastTheStepThatBuiltIt) {
    expectTheRowsOfACopy("WITH n, l ORDER BY n.name LIMIT 3 MATCH (n)-->(m) RETURN n.name, m.name, l + [m.name] ORDER BY n.name, m.name");
    expectTheRowsOfACopy("WITH collect({name: n.name, list: l}) AS rows UNWIND rows AS row RETURN row.name, row.list, size(row.list) ORDER BY row.name");
}

TEST_F(ConcatenatedListReadersTest, writesItToAProperty) {
    IRListSettings::setJoinsEveryList(true);
    runWrite("MATCH (n:Person) WHERE n.name = 'Remy' SET n.joined = [n.name, n.age] + [1, 2] + [n.isFrench]");

    IRListSettings::setJoinsEveryList(false);
    StringRowSink sink;
    runQuery("MATCH (n:Person) WHERE n.name = 'Remy' RETURN n.joined, size(n.joined), n.joined[3]", sink);

    const std::vector<StringRowSink::Row> expected {{"Remy, 32, 1, 2, true", "5", "2"}};
    EXPECT_EQ(sink.getRows(), expected);
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
