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

// The people grouped on whether they are French, each as a record of two properties, her
// node and a list
constexpr std::string_view COLLECTED =
    "MATCH (n:Person) WITH n ORDER BY n.name "
    "WITH n.isFrench AS french, min(n.age) AS youngest, "
    "collect({name: n.name, age: n.age, who: n, pair: [n.name, n.age]}) AS rows ";

bool contains(std::string_view text, std::string_view part) {
    return text.find(part) != std::string_view::npos;
}

}

// A collect of records keeps each record once, in the table of its type, and gathers the
// 8-byte handles of the rows. The list it answers reads as the list of maps it was: at every
// chunk size the rows are those of a collect that gathers the maps.
class CollectRecordsTest : public CallV3Test {
protected:
    CollectRecordsTest() {
        IRRecordSettings::setKeepsCollectedRecords(true);
    }

    ~CollectRecordsTest() override {
        IRRecordSettings::setKeepsCollectedRecords(_keptByDefault);
    }

    void rowsOf(std::string_view query, Rows& rows) {
        StringRowSink sink;
        runQuery(query, sink);
        rows = sink.getRows();
    }

    void planOf(std::string_view query, std::string& program) {
        StringRowSink sink;
        runQuery(std::string("EXPLAIN (nl) ") + std::string(query), sink);

        ASSERT_EQ(sink.getRows().size(), 1u);
        program = sink.getRows().front().back();
    }

    void expectTheRowsOfMaps(std::string_view query) {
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

    void expectTheRowsOfMapsOver(std::string_view read) {
        std::string query(COLLECTED);
        query += read;

        expectTheRowsOfMaps(query);
    }

    const bool _keptByDefault {IRRecordSettings::keepsCollectedRecords()};
};

TEST_F(CollectRecordsTest, keepsTheRecordsInATableAndBuildsNoMap) {
    std::string program;
    planOf(std::string(COLLECTED) + "UNWIND rows AS x RETURN french, x.name, x.age", program);

    EXPECT_TRUE(contains(program, "nl.keep_records")) << program;
    EXPECT_TRUE(contains(program, "nl.record_field")) << program;
    EXPECT_FALSE(contains(program, "nl.make_map")) << program;
    EXPECT_FALSE(contains(program, "nl.record_to_map")) << program;
    EXPECT_FALSE(contains(program, "nl.static_map_key")) << program;
}

TEST_F(CollectRecordsTest, buildsTheMapsWhereTheListIsReturned) {
    std::string program;
    planOf(std::string(COLLECTED) + "RETURN french, rows", program);

    EXPECT_TRUE(contains(program, "nl.keep_records")) << program;
    EXPECT_TRUE(contains(program, "nl.record_to_map")) << program;

    expectTheRowsOfMapsOver("RETURN french, youngest, rows ORDER BY french");
}

TEST_F(CollectRecordsTest, unwindsTheRecordsAndReadsTheirFields) {
    expectTheRowsOfMapsOver("UNWIND rows AS x RETURN french, x.name, x.age, x.who, x.pair ORDER BY x.name");
    expectTheRowsOfMapsOver("UNWIND rows AS x RETURN french, x ORDER BY x.name");
    expectTheRowsOfMapsOver("UNWIND rows AS x WITH french, x WHERE x.age >= youngest RETURN french, x.name, x.age + 1 ORDER BY x.name");
}

TEST_F(CollectRecordsTest, keepsTheFirstRecordHoldingTheMinimum) {
    expectTheRowsOfMapsOver("UNWIND [x IN rows WHERE x.age = youngest][..1] AS x "
                            "RETURN french, youngest, x.name, x.age, x.who, x.pair ORDER BY french");
}

TEST_F(CollectRecordsTest, filtersAndProjectsTheRecords) {
    expectTheRowsOfMapsOver("RETURN french, [x IN rows WHERE x.age > 30 | x.name], [x IN rows | x.age + 1] ORDER BY french");
    expectTheRowsOfMapsOver("RETURN french, [x IN rows WHERE x.age > 30], size([x IN rows WHERE x.name STARTS WITH 'M']) ORDER BY french");
    expectTheRowsOfMapsOver("RETURN french, any(x IN rows WHERE x.age = youngest), all(x IN rows WHERE x.age > 30) ORDER BY french");
    expectTheRowsOfMapsOver("RETURN french, reduce(total = 0, x IN rows | total + x.age) ORDER BY french");
}

TEST_F(CollectRecordsTest, aNullFieldDropsNoRecord) {
    expectTheRowsOfMaps("MATCH (n:Person) WITH n ORDER BY n.name "
                        "WITH collect({name: n.name, none: n.nothingNamesThis, nil: null}) AS rows "
                        "RETURN size(rows), [x IN rows | x.none], [x IN rows | x.nil][0], rows[0]");
}

TEST_F(CollectRecordsTest, collectsNoRecordOfNoRow) {
    expectTheRowsOfMaps("MATCH (n:Person) WHERE n.name = 'nobody' WITH collect({name: n.name}) AS rows RETURN size(rows), rows");
}

TEST_F(CollectRecordsTest, collectsWithoutAKey) {
    expectTheRowsOfMaps("MATCH (n:Person) WITH n ORDER BY n.name WITH collect({name: n.name, age: n.age}) AS rows "
                        "UNWIND rows AS x RETURN x.name, x.age");
}

TEST_F(CollectRecordsTest, collectsAConstantFieldBesideTheOthers) {
    expectTheRowsOfMaps("MATCH (n:Person) WITH n ORDER BY n.name WITH n.isFrench AS french, collect({name: n.name, kind: 'person', rank: 1}) AS rows "
                        "UNWIND rows AS x RETURN french, x.name, x.kind, x.rank ORDER BY x.name");
}

TEST_F(CollectRecordsTest, collectsARecordHoldingARecord) {
    expectTheRowsOfMaps("MATCH (n:Person) WITH n ORDER BY n.name WITH n.isFrench AS french, collect({name: n.name, inner: {age: n.age, who: n}}) AS rows "
                        "UNWIND rows AS x RETURN french, x.name, x.inner.age, x.inner.who, x.inner ORDER BY x.name");
}

TEST_F(CollectRecordsTest, collectsTwoListsOfRecords) {
    expectTheRowsOfMaps("MATCH (n:Person) WITH n ORDER BY n.name "
                        "WITH n.isFrench AS french, collect({name: n.name}) AS names, collect({age: n.age, name: n.name}) AS ages "
                        "RETURN french, [x IN names | x.name], [x IN ages WHERE x.age > 30 | x.name], names[0], ages[0].age ORDER BY french");
}

TEST_F(CollectRecordsTest, collectsDistinctRecordsAsMaps) {
    std::string program;
    planOf("MATCH (n:Person) WITH collect(DISTINCT {french: n.isFrench}) AS rows RETURN size(rows)", program);
    EXPECT_FALSE(contains(program, "nl.keep_records")) << program;

    Rows rows;
    rowsOf("MATCH (n:Person) WITH collect(DISTINCT {french: n.isFrench}) AS rows RETURN size(rows)", rows);

    Rows distinctValues;
    rowsOf("MATCH (n:Person) WITH DISTINCT n.isFrench AS french RETURN count(*)", distinctValues);
    EXPECT_EQ(rows, distinctValues);
}

TEST_F(CollectRecordsTest, collectsInABodyRunPerRowAsMaps) {
    const std::string_view query = "MATCH (n:Person) WITH n ORDER BY n.name LIMIT 4 "
                                   "CALL { WITH n MATCH (n)-->(m) WITH n, m ORDER BY m.name RETURN collect({name: m.name, of: n.name}) AS known } "
                                   "RETURN n.name, size(known), [x IN known | x.name], known[0].of";

    expectTheRowsOfMaps(query);
}

TEST_F(CollectRecordsTest, keepsTheRecordsOfTwoBranchesInOneTable) {
    expectTheRowsOfMaps("CALL { "
                        "MATCH (n:Person) WHERE n.isFrench WITH n ORDER BY n.name RETURN collect({name: n.name, age: n.age}) AS rows "
                        "UNION ALL "
                        "MATCH (n:Person) WHERE NOT n.isFrench WITH n ORDER BY n.name RETURN collect({name: n.name, age: n.age}) AS rows "
                        "} "
                        "UNWIND rows AS x RETURN x.name, x.age");
}

TEST_F(CollectRecordsTest, readsTheListAgainAfterAMatch) {
    expectTheRowsOfMapsOver("MATCH (p:Person) WHERE p.isFrench = french AND p.age = youngest "
                            "RETURN p.name, [x IN rows WHERE x.age = p.age | x.name], size(rows) ORDER BY p.name");
}

TEST_F(CollectRecordsTest, collectsRecordsAnOpCarriedAsMaps) {
    expectTheRowsOfMaps("MATCH (n:Person) WITH n, {name: n.name, age: n.age} AS m ORDER BY n.name DESC LIMIT 5 "
                        "WITH collect(m) AS rows UNWIND rows AS x RETURN x.name, x.age, size(rows)");
}

TEST_F(CollectRecordsTest, readsTheNodeARecordHolds) {
    expectTheRowsOfMapsOver("UNWIND rows AS x RETURN french, x.who.name, labels(x.who) ORDER BY x.name");
    expectTheRowsOfMapsOver("UNWIND rows AS x WITH x, x.who AS who MATCH (who)-->(f:Person) RETURN x.name, f.name ORDER BY x.name, f.name");
}

TEST_F(CollectRecordsTest, readsARecordAMissedOptionalMatchCarried) {
    expectTheRowsOfMapsOver("OPTIONAL MATCH (p:Person) WHERE p.name = 'nobody' "
                            "UNWIND rows AS x RETURN french, p, x.name ORDER BY x.name");
    expectTheRowsOfMapsOver("UNWIND rows AS x OPTIONAL MATCH (p:Person) WHERE p.name = x.name AND p.age > 30 "
                            "RETURN french, x.name, p.name ORDER BY x.name");
}

TEST_F(CollectRecordsTest, runsTheSameProgramTwice) {
    const std::string query = std::string(COLLECTED) + "UNWIND rows AS x RETURN french, x.name ORDER BY x.name";

    Rows first;
    Rows second;
    rowsOf(query, first);
    rowsOf(query, second);

    EXPECT_FALSE(first.empty());
    EXPECT_EQ(first, second);
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
