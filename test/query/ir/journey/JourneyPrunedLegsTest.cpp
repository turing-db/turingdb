#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "ParameterMap.h"
#include "ParameterValue.h"

#include "JourneyTest.h"

using namespace db;
using namespace turing::test;

namespace {

struct RowsAtChunkSize {
    size_t _chunkSize {0};
    Rows _rows;
};

}

// The customer's search over N legs, pruned after each one, with the window and the stations
// as parameters. This graph has no ROUTE edge, so its first MATCH names the interchanges. Of two
// legs arriving together the first collected is kept, so the rows depend on the chunk size.
class JourneyPrunedLegsTest : public JourneyTest {
protected:
    static constexpr std::string_view FIRST_LEG =
        "MATCH (o:STATION {crs: $origin}), (d:STATION {crs: $destination}) "
        "WITH o, d, ['DID', 'RDG', 'PAD'] AS interchanges "
        "MATCH (o)-[:WED]->(firstStop:MODE) "
        "WHERE CASE WHEN firstStop:FIXED "
        "THEN ($depart_before > firstStop.start AND $depart_from < firstStop.end) "
        "ELSE $depart_before >= firstStop.depart >= $depart_from "
        "END "
        "MATCH leg=(firstStop)-[:NEXT]->{0,99}(lastStop:MODE)-[t1:ARRIVE]->(inter:STATION) "
        "WHERE inter.crs IN interchanges "
        "AND NOT EXISTS {(lastStop)-[:NEXT|ARRIVE]->{2,20}(d)} "
        "AND (firstStop:FIXED OR firstStop.depart < t1.time) "
        "WITH *, CASE WHEN firstStop.start > $depart_from THEN firstStop.start ELSE $depart_from END AS fixedFrom, "
        "CASE WHEN firstStop.end < $depart_before THEN firstStop.end ELSE $depart_before END AS fixedBefore "
        "RETURN o, d, interchanges, firstStop.depart AS departure, (inter = d) AS arrived, inter AS prevCalling, "
        "[o] + nodes(leg) AS path, "
        "coalesce(lastStop.arrive, fixedFrom + lastStop.duration) + inter.minInterchange AS departAfter, "
        "coalesce(lastStop.arrive, fixedBefore + lastStop.duration) + inter.maxInterchange + 40 AS departBefore, "
        "coalesce(lastStop.arrive, fixedFrom + lastStop.duration) AS arrival, "
        "lastStop.nlc AS nlc ";

    static constexpr std::string_view NEXT_LEG =
        "NEXT "
        "WHEN NOT arrived THEN { "
        "MATCH (prevCalling)-[:WED]->(firstStop:MODE) "
        "WHERE CASE WHEN firstStop:FIXED "
        "THEN (departBefore > firstStop.start AND departAfter < firstStop.end) "
        "ELSE departBefore >= firstStop.depart >= departAfter "
        "END "
        "MATCH leg=(firstStop)((l:MODE)-[:NEXT]->(r:MODE)){0,99}(lastStop:MODE)-[t1:ARRIVE]->(inter:STATION) "
        "WHERE inter.crs IN interchanges "
        "AND (firstStop:FIXED OR firstStop.depart < t1.time) "
        "AND NOT EXISTS {(lastStop)-[:NEXT|ARRIVE]->{2,20}(d)} "
        "WITH *, CASE WHEN firstStop.start > arrival THEN firstStop.start ELSE arrival END AS fixedFrom "
        "RETURN o, d, interchanges, departure, (inter = d) AS arrived, inter AS prevCalling, "
        "path + nodes(leg) AS path, "
        "CASE WHEN lastStop:FIXED THEN fixedFrom + lastStop.duration ELSE lastStop.arrive END AS arrival, "
        "CASE WHEN lastStop:FIXED THEN fixedFrom + lastStop.duration + inter.minInterchange "
        "ELSE lastStop.arrive + inter.minInterchange END AS departAfter, "
        "CASE WHEN lastStop:FIXED THEN fixedFrom + lastStop.duration + inter.maxInterchange "
        "ELSE lastStop.arrive + inter.maxInterchange + 40 END AS departBefore, "
        "lastStop.nlc AS nlc "
        "} "
        "ELSE { "
        "RETURN o, d, interchanges, departure, arrived, prevCalling, path, arrival, departAfter, departBefore, nlc "
        "} ";

    static constexpr std::string_view PRUNE =
        "NEXT "
        "WITH o, d, interchanges, departure, arrived, prevCalling, min(arrival) AS best, "
        "collect({path: path, arrival: arrival, departAfter: departAfter, departBefore: departBefore, nlc: nlc}) AS rows "
        "UNWIND [x IN rows WHERE x.arrival = best][..1] AS x "
        "RETURN o, d, interchanges, departure, arrived, prevCalling, x.path AS path, x.arrival AS arrival, "
        "x.departAfter AS departAfter, x.departBefore AS departBefore, x.nlc AS nlc ";

    void writePrunedLegs(std::string& query, size_t legs) {
        query += FIRST_LEG;
        query += PRUNE;

        for (size_t leg = 1; leg < legs; leg++) {
            query += NEXT_LEG;
            query += PRUNE;
        }
    }

    void expectPrunedLegs(size_t legs, int64_t departFrom, int64_t departBefore, std::span<const RowsAtChunkSize> expected) {
        ParameterMap parameters;

        ParameterValue origin;
        origin.setString("OXF");
        parameters.set("origin", origin);

        ParameterValue destination;
        destination.setString("PAD");
        parameters.set("destination", destination);

        ParameterValue from;
        from.setInt64(departFrom);
        parameters.set("depart_from", from);

        ParameterValue before;
        before.setInt64(departBefore);
        parameters.set("depart_before", before);

        std::string query;
        writePrunedLegs(query, legs);

        for (const RowsAtChunkSize& rows : expected) {
            SCOPED_TRACE(rows._chunkSize);
            setChunkSize(rows._chunkSize);

            expectOrderedRows(query, parameters, rows._rows);
        }
    }
};

TEST_F(JourneyPrunedLegsTest, keepsTheEarliestArrivalOfOneLeg) {
    const Rows rows = {
        {"0", "3", "[DID, RDG, PAD]", "500", "false", "2", "[0, 28, 29, 2]", "525", "531", "615", "3149"},
        {"0", "3", "[DID, RDG, PAD]", "490", "false", "1", "[0, 36, 37, 1]", "502", "506", "587", "3128"},
        {"0", "3", "[DID, RDG, PAD]", "470", "false", "1", "[0, 32, 33, 1]", "500", "504", "585", "3128"},
        {"0", "3", "[DID, RDG, PAD]", "475", "false", "1", "[0, 34, 35, 1]", "510", "514", "595", "3128"},
        {"0", "3", "[DID, RDG, PAD]", "482", "false", "1", "[0, 8, 9, 1]", "497", "501", "582", "3128"},
        {"0", "3", "[DID, RDG, PAD]", "480", "true", "3", "[0, 22, 23, 24, 25, 3]", "545", "555", "675", "3087"},
    };

    const std::vector<RowsAtChunkSize> expected = {{1, rows}, {7, rows}, {65536, rows}};
    expectPrunedLegs(1, 470, 500, expected);
}

TEST_F(JourneyPrunedLegsTest, keepsTheEarliestArrivalOfTwoLegs) {
    const Rows rows = {
        {"0", "3", "[DID, RDG, PAD]", "500", "true", "3", "[0, 28, 29, 2, 18, 19, 3]", "560", "570", "690", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "490", "true", "3", "[0, 36, 37, 1, 11, 12, 13, 3]", "556", "566", "686", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "470", "true", "3", "[0, 32, 33, 1, 11, 12, 13, 3]", "556", "566", "686", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "470", "false", "2", "[0, 32, 33, 1, 16, 17, 2]", "520", "526", "610", "3149"},
        {"0", "3", "[DID, RDG, PAD]", "475", "true", "3", "[0, 34, 35, 1, 14, 15, 3]", "570", "580", "700", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "482", "true", "3", "[0, 8, 9, 1, 11, 12, 13, 3]", "556", "566", "686", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "482", "false", "2", "[0, 8, 9, 1, 16, 17, 2]", "520", "526", "610", "3149"},
        {"0", "3", "[DID, RDG, PAD]", "480", "true", "3", "[0, 22, 23, 24, 25, 3]", "545", "555", "675", "3087"},
    };

    const std::vector<RowsAtChunkSize> expected = {{1, rows}, {7, rows}, {65536, rows}};
    expectPrunedLegs(2, 470, 500, expected);
}

TEST_F(JourneyPrunedLegsTest, keepsTheEarliestArrivalOfThreeLegs) {
    const Rows rowsOfOneRowSteps = {
        {"0", "3", "[DID, RDG, PAD]", "500", "true", "3", "[0, 28, 29, 2, 18, 19, 3]", "560", "570", "690", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "490", "true", "3", "[0, 36, 37, 1, 11, 12, 13, 3]", "556", "566", "686", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "470", "true", "3", "[0, 32, 33, 1, 11, 12, 13, 3]", "556", "566", "686", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "475", "true", "3", "[0, 34, 35, 1, 14, 15, 3]", "570", "580", "700", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "482", "true", "3", "[0, 8, 9, 1, 11, 12, 13, 3]", "556", "566", "686", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "480", "true", "3", "[0, 22, 23, 24, 25, 3]", "545", "555", "675", "3087"},
    };

    const Rows rowsOfLargerSteps = {
        {"0", "3", "[DID, RDG, PAD]", "500", "true", "3", "[0, 28, 29, 2, 18, 19, 3]", "560", "570", "690", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "470", "true", "3", "[0, 32, 33, 1, 16, 17, 2, 12, 13, 3]", "556", "566", "686", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "482", "true", "3", "[0, 8, 9, 1, 16, 17, 2, 12, 13, 3]", "556", "566", "686", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "490", "true", "3", "[0, 36, 37, 1, 11, 12, 13, 3]", "556", "566", "686", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "475", "true", "3", "[0, 34, 35, 1, 14, 15, 3]", "570", "580", "700", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "480", "true", "3", "[0, 22, 23, 24, 25, 3]", "545", "555", "675", "3087"},
    };

    const std::vector<RowsAtChunkSize> expected = {{1, rowsOfOneRowSteps}, {7, rowsOfLargerSteps}, {65536, rowsOfLargerSteps}};
    expectPrunedLegs(3, 470, 500, expected);
}

TEST_F(JourneyPrunedLegsTest, keepsTheEarliestArrivalOfFourLegs) {
    const Rows rowsOfOneRowSteps = {
        {"0", "3", "[DID, RDG, PAD]", "500", "true", "3", "[0, 28, 29, 2, 18, 19, 3]", "560", "570", "690", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "490", "true", "3", "[0, 36, 37, 1, 11, 12, 13, 3]", "556", "566", "686", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "470", "true", "3", "[0, 32, 33, 1, 11, 12, 13, 3]", "556", "566", "686", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "475", "true", "3", "[0, 34, 35, 1, 14, 15, 3]", "570", "580", "700", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "482", "true", "3", "[0, 8, 9, 1, 11, 12, 13, 3]", "556", "566", "686", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "480", "true", "3", "[0, 22, 23, 24, 25, 3]", "545", "555", "675", "3087"},
    };

    const Rows rowsOfLargerSteps = {
        {"0", "3", "[DID, RDG, PAD]", "500", "true", "3", "[0, 28, 29, 2, 18, 19, 3]", "560", "570", "690", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "470", "true", "3", "[0, 32, 33, 1, 16, 17, 2, 12, 13, 3]", "556", "566", "686", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "482", "true", "3", "[0, 8, 9, 1, 16, 17, 2, 12, 13, 3]", "556", "566", "686", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "490", "true", "3", "[0, 36, 37, 1, 11, 12, 13, 3]", "556", "566", "686", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "475", "true", "3", "[0, 34, 35, 1, 14, 15, 3]", "570", "580", "700", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "480", "true", "3", "[0, 22, 23, 24, 25, 3]", "545", "555", "675", "3087"},
    };

    const std::vector<RowsAtChunkSize> expected = {{1, rowsOfOneRowSteps}, {7, rowsOfLargerSteps}, {65536, rowsOfLargerSteps}};
    expectPrunedLegs(4, 470, 500, expected);
}

TEST_F(JourneyPrunedLegsTest, keepsTheEarliestArrivalOfFourLegsAllDay) {
    const Rows rowsOfOneRowSteps = {
        {"0", "3", "[DID, RDG, PAD]", "520", "true", "3", "[0, 38, 5, 3]", "580", "590", "710", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "500", "true", "3", "[0, 28, 29, 2, 18, 19, 3]", "560", "570", "690", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "490", "true", "3", "[0, 36, 37, 1, 11, 12, 13, 3]", "556", "566", "686", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "470", "true", "3", "[0, 32, 33, 1, 11, 12, 13, 3]", "556", "566", "686", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "475", "true", "3", "[0, 34, 35, 1, 14, 15, 3]", "570", "580", "700", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "482", "true", "3", "[0, 8, 9, 1, 11, 12, 13, 3]", "556", "566", "686", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "480", "true", "3", "[0, 22, 23, 24, 25, 3]", "545", "555", "675", "3087"},
    };

    const Rows rowsOfSevenRowSteps = {
        {"0", "3", "[DID, RDG, PAD]", "520", "true", "3", "[0, 38, 5, 3]", "580", "590", "710", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "470", "true", "3", "[0, 32, 33, 1, 16, 17, 2, 12, 13, 3]", "556", "566", "686", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "500", "true", "3", "[0, 28, 29, 2, 18, 19, 3]", "560", "570", "690", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "490", "true", "3", "[0, 36, 37, 1, 11, 12, 13, 3]", "556", "566", "686", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "475", "true", "3", "[0, 34, 35, 1, 14, 15, 3]", "570", "580", "700", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "482", "true", "3", "[0, 8, 9, 1, 11, 12, 13, 3]", "556", "566", "686", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "480", "true", "3", "[0, 22, 23, 24, 25, 3]", "545", "555", "675", "3087"},
    };

    const Rows rowsOfWholeChunks = {
        {"0", "3", "[DID, RDG, PAD]", "520", "true", "3", "[0, 38, 5, 3]", "580", "590", "710", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "470", "true", "3", "[0, 32, 33, 1, 16, 17, 2, 12, 13, 3]", "556", "566", "686", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "482", "true", "3", "[0, 8, 9, 1, 16, 17, 2, 12, 13, 3]", "556", "566", "686", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "500", "true", "3", "[0, 28, 29, 2, 18, 19, 3]", "560", "570", "690", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "490", "true", "3", "[0, 36, 37, 1, 11, 12, 13, 3]", "556", "566", "686", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "475", "true", "3", "[0, 34, 35, 1, 14, 15, 3]", "570", "580", "700", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "480", "true", "3", "[0, 22, 23, 24, 25, 3]", "545", "555", "675", "3087"},
    };

    const std::vector<RowsAtChunkSize> expected = {{1, rowsOfOneRowSteps}, {7, rowsOfSevenRowSteps}, {65536, rowsOfWholeChunks}};
    expectPrunedLegs(4, 0, 1440, expected);
}
