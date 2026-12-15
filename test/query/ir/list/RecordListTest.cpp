#include <gtest/gtest.h>

#include <stddef.h>

#include <string>
#include <string_view>
#include <vector>

#include "IRRecordSettings.h"

#include "CallV3Test.h"
#include "StringRowSink.h"

using namespace db;
using namespace turing::test;

namespace {

using Rows = std::vector<StringRowSink::Row>;

constexpr size_t CHUNK_SIZES[] = {1, 7, 65536};

// The people grouped on whether they are French, each as a record, in a list of 8-byte handles
constexpr std::string_view COLLECTED =
    "MATCH (n:Person) WITH n ORDER BY n.name "
    "WITH n.isFrench AS french, collect({name: n.name, age: n.age}) AS rows ";

}

// Every reader of a list, over a list of records kept by handle: each answers what it answers
// over the list of maps, at every chunk size.
class RecordListTest : public CallV3Test {
protected:
    RecordListTest() {
        IRRecordSettings::setKeepsCollectedRecords(true);
    }

    ~RecordListTest() override {
        IRRecordSettings::setKeepsCollectedRecords(_keptByDefault);
    }

    void rowsOf(std::string_view query, Rows& rows) {
        StringRowSink sink;
        runQuery(query, sink);
        rows = sink.getRows();
    }

    void expectTheRowsOfMaps(std::string_view read) {
        std::string query(COLLECTED);
        query += read;

        IRRecordSettings::setKeepsCollectedRecords(false);
        setChunkSize(65536);

        Rows maps;
        rowsOf(query, maps);
        EXPECT_FALSE(maps.empty()) << query;

        IRRecordSettings::setKeepsCollectedRecords(true);

        for (const size_t chunkSize : CHUNK_SIZES) {
            setChunkSize(chunkSize);

            Rows kept;
            rowsOf(query, kept);
            EXPECT_EQ(kept, maps) << "chunk size " << chunkSize << ": " << query;
        }
    }

    const bool _keptByDefault {IRRecordSettings::keepsCollectedRecords()};
};

TEST_F(RecordListTest, returnsTheListAndListsOfIt) {
    expectTheRowsOfMaps("RETURN french, rows ORDER BY french");
    expectTheRowsOfMaps("RETURN french, [rows, rows[..1]], {all: rows} ORDER BY french");
    expectTheRowsOfMaps("RETURN french, rows + rows[..1], rows + [{name: 'x', age: 0}], [1] + rows ORDER BY french");
}

TEST_F(RecordListTest, readsItsSizeAndItsElements) {
    expectTheRowsOfMaps("RETURN french, size(rows), rows[0], rows[-1], rows[9], rows[0].name, rows[-1].age ORDER BY french");
    expectTheRowsOfMaps("RETURN french, head(rows), last(rows), tail(rows), reverse(rows) ORDER BY french");
    expectTheRowsOfMaps("RETURN french, head(rows).name, last(rows).age, size(tail(rows)), isEmpty(rows) ORDER BY french");
}

TEST_F(RecordListTest, slicesIt) {
    expectTheRowsOfMaps("RETURN french, rows[1..3], rows[..2], rows[2..], rows[-1..] ORDER BY french");
    expectTheRowsOfMaps("RETURN french, [x IN rows[..2] | x.name], rows[..1][0].age ORDER BY french");
}

TEST_F(RecordListTest, testsMembershipAndEquality) {
    expectTheRowsOfMaps("RETURN french, rows[0] IN rows, {name: 'nobody', age: 1} IN rows, rows = rows, rows = tail(rows) ORDER BY french");
    expectTheRowsOfMaps("RETURN french, rows[0] = {name: rows[0].name, age: rows[0].age}, rows[0] = rows[1] ORDER BY french");
}

TEST_F(RecordListTest, runsABodyOverItsElements) {
    expectTheRowsOfMaps("RETURN french, [x IN rows WHERE x.age > 30], [x IN rows | x], [x IN rows | x.name] ORDER BY french");
    expectTheRowsOfMaps("RETURN french, [x IN rows | {name: x.name, older: x.age + 1}], [x IN rows | [x, x.age]] ORDER BY french");
    expectTheRowsOfMaps("RETURN french, any(x IN rows WHERE x.age > 30), none(x IN rows WHERE x.name = 'nobody'), "
                        "single(x IN rows WHERE x.name = 'Remy') ORDER BY french");
    expectTheRowsOfMaps("RETURN french, reduce(names = [], x IN rows | names + [x.name]), reduce(last = null, x IN rows | x) ORDER BY french");
}

TEST_F(RecordListTest, unwindsIt) {
    expectTheRowsOfMaps("UNWIND rows AS x RETURN french, x, x.name ORDER BY x.name");
    expectTheRowsOfMaps("UNWIND rows AS x WITH french, x ORDER BY x.age DESC, x.name LIMIT 3 RETURN french, x.name, x.age");
    expectTheRowsOfMaps("UNWIND rows AS x UNWIND rows AS y WITH french, x, y WHERE x.name < y.name RETURN french, count(*) ORDER BY french");
    expectTheRowsOfMaps("UNWIND [x IN rows WHERE x.age > 30][..2] AS x RETURN french, x.name ORDER BY x.name");
}

TEST_F(RecordListTest, keysOnARecordOfIt) {
    expectTheRowsOfMaps("UNWIND rows AS x RETURN x, count(*) ORDER BY x.name");
    expectTheRowsOfMaps("UNWIND rows + rows AS x WITH DISTINCT x RETURN x.name ORDER BY x.name");
    expectTheRowsOfMaps("UNWIND rows AS x RETURN x.name ORDER BY x DESC");
    expectTheRowsOfMaps("UNWIND rows AS x WITH french, collect(x) AS again RETURN french, again, [y IN again | y.name] ORDER BY french");
    expectTheRowsOfMaps("UNWIND rows AS x RETURN french, min(x), max(x) ORDER BY french");
}

TEST_F(RecordListTest, readsARecordAsAMap) {
    expectTheRowsOfMaps("UNWIND rows AS x RETURN keys(x), x['name'], x {.name, extra: x.age}, x IS NULL ORDER BY x.name");
    expectTheRowsOfMaps("UNWIND rows AS x RETURN CASE WHEN x.age > 30 THEN x ELSE {name: 'young'} END, coalesce(x, {name: 'none'}) ORDER BY x.name");
    expectTheRowsOfMaps("UNWIND rows AS x RETURN toString(x.age), x.missing, x = {name: x.name, age: x.age} ORDER BY x.name");
}

TEST_F(RecordListTest, carriesItThroughTheClausesAfter) {
    expectTheRowsOfMaps("MATCH (p:Person) WHERE p.isFrench = french WITH p, rows ORDER BY p.name LIMIT 3 "
                        "RETURN p.name, size(rows), [x IN rows WHERE x.name = p.name | x.age] ORDER BY p.name");
    expectTheRowsOfMaps("OPTIONAL MATCH (p:Person) WHERE p.name = 'nobody' RETURN french, p, rows[0].name, size(rows) ORDER BY french");
    expectTheRowsOfMaps("WITH french, rows ORDER BY french DESC SKIP 1 RETURN french, [x IN rows | x.name]");
    expectTheRowsOfMaps("CALL { WITH rows UNWIND rows AS x RETURN max(x.age) AS oldest } RETURN french, oldest ORDER BY french");
    expectTheRowsOfMaps("WITH french, rows WHERE EXISTS { MATCH (p:Person) WHERE p.name = rows[0].name } RETURN french, rows[0].name ORDER BY french");
}

TEST_F(RecordListTest, writesItToAProperty) {
    runWrite("MATCH (n:Person) WITH n ORDER BY n.name WITH collect({name: n.name, age: n.age}) AS rows "
             "MATCH (r:Person) WHERE r.name = 'Remy' SET r.everyone = rows, r.first = rows[0]");

    Rows rows;
    rowsOf("MATCH (r:Person) WHERE r.name = 'Remy' RETURN size(r.everyone), r.everyone[0] = r.first, r.first.name IS NOT NULL", rows);

    Rows people;
    rowsOf("MATCH (n:Person) RETURN count(n), true AS same, true AS named", people);
    EXPECT_EQ(rows, people);
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
