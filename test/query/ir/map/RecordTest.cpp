#include <gtest/gtest.h>

#include <string>
#include <string_view>
#include <vector>

#include "CallV3Test.h"
#include "StringRowSink.h"

using namespace db;
using namespace turing::test;

namespace {

using Rows = std::vector<StringRowSink::Row>;

// The record of every person: two properties, the node, a list and a constant
constexpr std::string_view RECORD = "MATCH (n:Person) WITH n, {name: n.name, age: n.age, who: n, pair: [n.name, n.age], tag: 'p'} AS m ";

bool contains(std::string_view text, std::string_view part) {
    return text.find(part) != std::string_view::npos;
}

}

// A map literal whose values are read per row is a record: the plan knows its keys and the
// type of each one's values. A key read takes the column the value came from, and the map is
// built only where the record is read as a map, which it still is to every op that reads one.
class RecordTest : public CallV3Test {
protected:
    void rowsOf(std::string_view query, Rows& rows) {
        StringRowSink sink;
        runQuery(query, sink);
        rows = sink.getRows();
    }

    void planOf(std::string_view dialect, std::string_view query, std::string& program) {
        std::string explain("EXPLAIN (");
        explain += dialect;
        explain += ") ";
        explain += query;

        StringRowSink sink;
        runQuery(explain, sink);

        ASSERT_EQ(sink.getRows().size(), 1u);
        program = sink.getRows().front().back();
    }

    // The rows of @param read over the record of every person are those of @param direct,
    // which reads the same values with no map
    void expectSameRows(std::string_view read, std::string_view direct) {
        std::string query(RECORD);
        query += read;

        Rows recordRows;
        Rows directRows;
        rowsOf(query, recordRows);
        rowsOf(direct, directRows);

        EXPECT_FALSE(directRows.empty()) << direct;
        EXPECT_EQ(recordRows, directRows) << query;
    }
};

TEST_F(RecordTest, typesAMapLiteralByItsKeys) {
    std::string program;
    planOf("db", "MATCH (n:Person) RETURN {name: n.name, age: n.age} AS m", program);

    EXPECT_TRUE(contains(program, "!storage.record<age: !storage.nullable<i64>, name: !storage.nullable<!storage.string>>")) << program;
}

TEST_F(RecordTest, aMapOfLiteralsStaysAConstantMap) {
    std::string program;
    planOf("db", "MATCH (n:Person) RETURN {name: 'x', age: 1} AS m", program);

    EXPECT_FALSE(contains(program, "!storage.record")) << program;
    EXPECT_FALSE(contains(program, "db.make_map")) << program;
}

TEST_F(RecordTest, readsAKeyOffTheColumnItWasBuiltFrom) {
    std::string program;
    planOf("nl", "MATCH (n:Person) WITH {name: n.name, age: n.age} AS m RETURN m.name, m.age", program);

    EXPECT_FALSE(contains(program, "nl.make_map")) << program;
    EXPECT_FALSE(contains(program, "nl.static_map_key")) << program;
    EXPECT_FALSE(contains(program, "nl.record_field")) << program;

    expectSameRows("RETURN m.name, m.age ORDER BY m.name", "MATCH (n:Person) RETURN n.name, n.age ORDER BY n.name");
}

TEST_F(RecordTest, buildsTheMapWhereItIsReadAsOne) {
    std::string program;
    planOf("nl", "MATCH (n:Person) WITH {name: n.name, age: n.age} AS m RETURN m, m.age", program);

    EXPECT_TRUE(contains(program, "nl.make_map")) << program;
    EXPECT_FALSE(contains(program, "nl.static_map_key")) << program;
}

TEST_F(RecordTest, readsAKeyOfARecordAnOpCarried) {
    const std::string_view query = "MATCH (n:Person) WITH n, {name: n.name, age: n.age} AS m ORDER BY n.name LIMIT 3 RETURN m.name, m.age";

    std::string program;
    planOf("nl", query, program);
    EXPECT_TRUE(contains(program, "nl.record_field")) << program;

    Rows rows;
    Rows direct;
    rowsOf(query, rows);
    rowsOf("MATCH (n:Person) WITH n ORDER BY n.name LIMIT 3 RETURN n.name, n.age", direct);

    EXPECT_EQ(rows.size(), 3u);
    EXPECT_EQ(rows, direct);
}

TEST_F(RecordTest, readsEveryKindOfField) {
    expectSameRows("RETURN m.name, m.age, m.who, m.pair, m.tag ORDER BY m.name",
                   "MATCH (n:Person) RETURN n.name, n.age, n, [n.name, n.age], 'p' ORDER BY n.name");
    expectSameRows("WITH m ORDER BY m.name LIMIT 4 RETURN m.name, m.age, m.who, m.pair, m.tag",
                   "MATCH (n:Person) WITH n ORDER BY n.name LIMIT 4 RETURN n.name, n.age, n, [n.name, n.age], 'p'");
}

TEST_F(RecordTest, aKeyTheRecordLacksReadsNull) {
    expectSameRows("RETURN m.name, m.missing, m.missing IS NULL ORDER BY m.name",
                   "MATCH (n:Person) RETURN n.name, null, true ORDER BY n.name");
}

TEST_F(RecordTest, aNullValueIsAFieldHoldingNull) {
    Rows rows;
    rowsOf("MATCH (n:Person) WITH {name: n.name, none: n.nothingNamesThis, nil: null} AS m "
           "RETURN m.name, m.none, m.nil, size(keys(m)) ORDER BY m.name LIMIT 1",
           rows);

    ASSERT_EQ(rows.size(), 1u);
    EXPECT_EQ(rows.front()[1], "null");
    EXPECT_EQ(rows.front()[2], "null");
    EXPECT_EQ(rows.front()[3], "3");
}

TEST_F(RecordTest, readsAFieldOfAFieldThatIsARecord) {
    expectSameRows("WITH {inner: m, depth: 2} AS outer RETURN outer.inner.name, outer.inner.age, outer.depth ORDER BY outer.inner.name",
                   "MATCH (n:Person) RETURN n.name, n.age, 2 ORDER BY n.name");
    expectSameRows("WITH {inner: m} AS outer ORDER BY outer.inner.name LIMIT 3 RETURN outer.inner.name, outer.inner.pair",
                   "MATCH (n:Person) WITH n ORDER BY n.name LIMIT 3 RETURN n.name, [n.name, n.age]");
}

TEST_F(RecordTest, computesOverTheFieldsItReads) {
    expectSameRows("RETURN m.name + '!', m.age + 1, m.age > 30, toString(m.age), size(m.pair) ORDER BY m.name",
                   "MATCH (n:Person) RETURN n.name + '!', n.age + 1, n.age > 30, toString(n.age), 2 ORDER BY n.name");
    expectSameRows("WHERE m.age > 30 RETURN m.name ORDER BY m.name",
                   "MATCH (n:Person) WHERE n.age > 30 RETURN n.name ORDER BY n.name");
    expectSameRows("RETURN CASE WHEN m.age > 30 THEN m.age ELSE 0 END, coalesce(m.missing, m.age) ORDER BY m.name",
                   "MATCH (n:Person) RETURN CASE WHEN n.age > 30 THEN n.age ELSE 0 END, n.age ORDER BY n.name");
}

TEST_F(RecordTest, isAMapToWhateverReadsAMap) {
    Rows rows;

    rowsOf(std::string(RECORD) + "WHERE m.name = 'Remy' RETURN {age: m.age, name: m.name} AS r, keys({age: m.age, name: m.name})", rows);
    ASSERT_EQ(rows.size(), 1u);

    Rows constant;
    rowsOf("RETURN {age: 32, name: 'Remy'} AS r, ['age', 'name']", constant);
    EXPECT_EQ(rows, constant);

    rowsOf(std::string(RECORD) + "WITH {age: m.age, name: m.name} AS r WHERE r = {name: 'Remy', age: 32} RETURN r['name'], r.age", rows);
    const Rows remy {{"Remy", "32"}};
    EXPECT_EQ(rows, remy);
}

TEST_F(RecordTest, groupsOrdersAndDedupsOnTheMap) {
    Rows byRecord;
    Rows byField;

    rowsOf("MATCH (n:Person) WITH {french: n.isFrench} AS m RETURN m.french, count(*) ORDER BY m.french", byRecord);
    rowsOf("MATCH (n:Person) RETURN n.isFrench, count(*) ORDER BY n.isFrench", byField);
    EXPECT_EQ(byRecord, byField);

    rowsOf("MATCH (n:Person) WITH DISTINCT {french: n.isFrench} AS m RETURN m.french ORDER BY m.french", byRecord);
    rowsOf("MATCH (n:Person) WITH DISTINCT n.isFrench AS french RETURN french ORDER BY french", byField);
    EXPECT_EQ(byRecord, byField);

    rowsOf("MATCH (n:Person) WITH {name: n.name} AS m RETURN m.name ORDER BY m DESC", byRecord);
    rowsOf("MATCH (n:Person) RETURN n.name ORDER BY n.name DESC", byField);
    EXPECT_EQ(byRecord, byField);
}

TEST_F(RecordTest, mixesWithMapsOfOtherKeys) {
    Rows rows;

    rowsOf("MATCH (n:Person) WHERE n.name = 'Remy' "
           "WITH n, CASE WHEN n.age > 30 THEN {name: n.name} ELSE {other: n.age} END AS m "
           "RETURN m.name, m.other, [m, {k: n.age}][1].k",
           rows);

    const Rows expected {{"Remy", "null", "32"}};
    EXPECT_EQ(rows, expected);
}

TEST_F(RecordTest, readsThePropertiesOfANodeItHolds) {
    expectSameRows("RETURN m.who.name, m.who.age, labels(m.who) ORDER BY m.name",
                   "MATCH (n:Person) RETURN n.name, n.age, labels(n) ORDER BY n.name");
    expectSameRows("WITH m, m.who AS who MATCH (who)-->(f:Person) RETURN m.name, f.name ORDER BY m.name, f.name",
                   "MATCH (n:Person)-->(f:Person) RETURN n.name, f.name ORDER BY n.name, f.name");
}

TEST_F(RecordTest, keepsItsKeysThroughASubqueryThatReturnsIt) {
    Rows rows;
    Rows direct;

    rowsOf("CALL { MATCH (n:Person) RETURN {name: n.name, age: n.age} AS r } RETURN r.name, r.age + 1 ORDER BY r.name", rows);
    rowsOf("MATCH (n:Person) RETURN n.name, n.age + 1 ORDER BY n.name", direct);
    EXPECT_EQ(rows, direct);
}

TEST_F(RecordTest, readsAKeyOfTheRecordsTwoBranchesReturn) {
    Rows rows;
    Rows direct;

    rowsOf("CALL { MATCH (n:Person) WHERE n.isFrench RETURN {name: n.name, key: n.age} AS r "
           "UNION ALL MATCH (n:Person) WHERE NOT n.isFrench RETURN {name: n.name, key: n.name} AS r } "
           "RETURN r.name, r.key ORDER BY r.name",
           rows);
    rowsOf("MATCH (n:Person) RETURN n.name, CASE WHEN n.isFrench THEN n.age ELSE n.name END ORDER BY n.name", direct);
    EXPECT_EQ(rows, direct);

    rowsOf("CALL { MATCH (n:Person) WHERE n.isFrench RETURN {name: n.name} AS r "
           "UNION ALL MATCH (n:Person) WHERE NOT n.isFrench RETURN {name: n.name} AS r } "
           "RETURN r.name ORDER BY r.name",
           rows);
    rowsOf("MATCH (n:Person) RETURN n.name ORDER BY n.name", direct);
    EXPECT_EQ(rows, direct);
}

TEST_F(RecordTest, readsAKeyOfARecordAMissedOptionalMatchLeftNull) {
    Rows rows;

    rowsOf("MATCH (n:Person) WHERE n.name = 'Remy' "
           "OPTIONAL MATCH (n)-[:NO_SUCH_EDGE]->(m) WITH n, m "
           "CALL { WITH n, m WITH n, m WHERE m IS NOT NULL RETURN {name: n.name} AS r } "
           "RETURN n.name, r.name",
           rows);
    EXPECT_TRUE(rows.empty());

    rowsOf("MATCH (n:Person) WHERE n.name = 'Remy' "
           "OPTIONAL MATCH (n)-[:NO_SUCH_EDGE]->(m) WITH n, {friend: m.name, of: n.name} AS r "
           "RETURN r.friend, r.of, r.friend IS NULL",
           rows);
    const Rows expected {{"null", "Remy", "true"}};
    EXPECT_EQ(rows, expected);
}

TEST_F(RecordTest, readsAKeyOfTheRecordsAComprehensionBuilds) {
    expectSameRows("RETURN m.name, [x IN [y IN range(1, 3) | {v: y, w: m.age}] | x.v], [x IN [y IN range(1, 2) | {v: y, w: m.name}] WHERE x.v > 1 | x.w] ORDER BY m.name",
                   "MATCH (n:Person) RETURN n.name, [1, 2, 3], [n.name] ORDER BY n.name");
}

TEST_F(RecordTest, readsAKeyInABodyRunPerRow) {
    expectSameRows("WHERE EXISTS { MATCH (p:Person) WHERE p.name = m.name AND p.age = m.age } RETURN m.name ORDER BY m.name",
                   "MATCH (n:Person) WHERE n.age IS NOT NULL RETURN n.name ORDER BY n.name");
    expectSameRows("RETURN m.name, COUNT { MATCH (p:Person) WHERE p.name < m.name } ORDER BY m.name",
                   "MATCH (n:Person) RETURN n.name, COUNT { MATCH (p:Person) WHERE p.name < n.name } ORDER BY n.name");
}

TEST_F(RecordTest, isWrittenToAPropertyAsAMap) {
    runWrite("MATCH (n:Person) WHERE n.name = 'Remy' SET n.card = {name: n.name, age: n.age}");

    Rows rows;
    rowsOf("MATCH (n:Person) WHERE n.name = 'Remy' RETURN n.card.name, n.card.age, n.card = {age: 32, name: 'Remy'}", rows);

    const Rows expected {{"Remy", "32", "true"}};
    EXPECT_EQ(rows, expected);
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
