#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <string>
#include <string_view>

#include "IRListSettings.h"
#include "IRRecordSettings.h"
#include "ParameterMap.h"
#include "ParameterValue.h"

#include "JourneyTest.h"

using namespace db;
using namespace turing::test;

// The customer's search over N legs, pruned after each one, with the window and the stations
// as parameters. This graph has no ROUTE edge, so its first MATCH names the interchanges. Of two
// legs arriving together the first collected is kept, which is the same one at every chunk size.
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

    static void setParameters(int64_t departFrom, int64_t departBefore, ParameterMap& parameters) {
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
    }

    void expectPrunedLegs(size_t legs, int64_t departFrom, int64_t departBefore, const Rows& expected) {
        ParameterMap parameters;
        setParameters(departFrom, departBefore, parameters);

        std::string query;
        writePrunedLegs(query, legs);

        for (const size_t chunkSize : {1, 7, 65536}) {
            SCOPED_TRACE(chunkSize);
            setChunkSize(chunkSize);

            expectOrderedRows(query, parameters, expected);
        }
    }
};

// The second leg's WHEN has no ELSE: its one branch calls its tail from the tail of the
// branch's dependent join, so the WHEN's tail is made ahead of that one. A LIMIT in front of
// the prune keeps the WHEN's row buffer, and gives the rows the prune is to see.
TEST_F(JourneyPrunedLegsTest, prunesTheLegsOfAWhenWithOneBranch) {
    ParameterMap parameters;
    setParameters(470, 500, parameters);

    std::string nextLeg(NEXT_LEG);
    nextLeg.erase(nextLeg.find("ELSE {"));

    const std::string firstLeg = std::string(FIRST_LEG) + std::string(PRUNE);
    const std::string query = firstLeg + nextLeg + std::string(PRUNE);
    const std::string buffered = firstLeg + nextLeg + "NEXT RETURN o, d, interchanges, departure, arrived, prevCalling, path, arrival, departAfter, departBefore, nlc LIMIT 1000000 " + std::string(PRUNE);

    Rows expected;
    run(buffered, &parameters, expected);
    ASSERT_FALSE(expected.empty());

    Rows plan;
    run("EXPLAIN (nl) " + query, &parameters, plan);
    ASSERT_EQ(plan.size(), 1u);

    const std::string& program = plan.front().back();
    EXPECT_NE(program.find("nl.dependent_enter"), std::string::npos) << program;
    EXPECT_EQ(program.find("nl.row_buffer"), std::string::npos) << program;

    for (const size_t chunkSize : {1, 7, 65536}) {
        SCOPED_TRACE(chunkSize);
        setChunkSize(chunkSize);

        expectOrderedRows(query, parameters, expected);
    }
}

TEST_F(JourneyPrunedLegsTest, keepsTheEarliestArrivalOfOneLeg) {
    const Rows rows = {
        {"0", "3", "[DID, RDG, PAD]", "500", "false", "2", "[0, 28, 29, 2]", "525", "531", "615", "3149"},
        {"0", "3", "[DID, RDG, PAD]", "490", "false", "1", "[0, 36, 37, 1]", "502", "506", "587", "3128"},
        {"0", "3", "[DID, RDG, PAD]", "470", "false", "1", "[0, 32, 33, 1]", "500", "504", "585", "3128"},
        {"0", "3", "[DID, RDG, PAD]", "475", "false", "1", "[0, 34, 35, 1]", "510", "514", "595", "3128"},
        {"0", "3", "[DID, RDG, PAD]", "482", "false", "1", "[0, 8, 9, 1]", "497", "501", "582", "3128"},
        {"0", "3", "[DID, RDG, PAD]", "480", "true", "3", "[0, 22, 23, 24, 25, 3]", "545", "555", "675", "3087"},
    };

    expectPrunedLegs(1, 470, 500, rows);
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

    expectPrunedLegs(2, 470, 500, rows);
}

TEST_F(JourneyPrunedLegsTest, keepsTheEarliestArrivalOfThreeLegs) {
    const Rows rows = {
        {"0", "3", "[DID, RDG, PAD]", "500", "true", "3", "[0, 28, 29, 2, 18, 19, 3]", "560", "570", "690", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "490", "true", "3", "[0, 36, 37, 1, 11, 12, 13, 3]", "556", "566", "686", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "470", "true", "3", "[0, 32, 33, 1, 11, 12, 13, 3]", "556", "566", "686", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "475", "true", "3", "[0, 34, 35, 1, 14, 15, 3]", "570", "580", "700", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "482", "true", "3", "[0, 8, 9, 1, 11, 12, 13, 3]", "556", "566", "686", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "480", "true", "3", "[0, 22, 23, 24, 25, 3]", "545", "555", "675", "3087"},
    };

    expectPrunedLegs(3, 470, 500, rows);
}

TEST_F(JourneyPrunedLegsTest, keepsTheEarliestArrivalOfFourLegs) {
    const Rows rows = {
        {"0", "3", "[DID, RDG, PAD]", "500", "true", "3", "[0, 28, 29, 2, 18, 19, 3]", "560", "570", "690", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "490", "true", "3", "[0, 36, 37, 1, 11, 12, 13, 3]", "556", "566", "686", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "470", "true", "3", "[0, 32, 33, 1, 11, 12, 13, 3]", "556", "566", "686", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "475", "true", "3", "[0, 34, 35, 1, 14, 15, 3]", "570", "580", "700", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "482", "true", "3", "[0, 8, 9, 1, 11, 12, 13, 3]", "556", "566", "686", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "480", "true", "3", "[0, 22, 23, 24, 25, 3]", "545", "555", "675", "3087"},
    };

    expectPrunedLegs(4, 470, 500, rows);
}

TEST_F(JourneyPrunedLegsTest, keepsTheEarliestArrivalOfFourLegsAllDay) {
    const Rows rows = {
        {"0", "3", "[DID, RDG, PAD]", "520", "true", "3", "[0, 38, 5, 3]", "580", "590", "710", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "500", "true", "3", "[0, 28, 29, 2, 18, 19, 3]", "560", "570", "690", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "490", "true", "3", "[0, 36, 37, 1, 11, 12, 13, 3]", "556", "566", "686", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "470", "true", "3", "[0, 32, 33, 1, 11, 12, 13, 3]", "556", "566", "686", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "475", "true", "3", "[0, 34, 35, 1, 14, 15, 3]", "570", "580", "700", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "482", "true", "3", "[0, 8, 9, 1, 11, 12, 13, 3]", "556", "566", "686", "3087"},
        {"0", "3", "[DID, RDG, PAD]", "480", "true", "3", "[0, 22, 23, 24, 25, 3]", "545", "555", "675", "3087"},
    };

    expectPrunedLegs(4, 0, 1440, rows);
}

// The legs after the first are the same Cypher, so they ask the same two factors: the
// departures of a station and where a boarding takes you. The program holds one table per
// factor, which the joins of every such leg name. Here the second leg still reads the
// interchanges as the list literal of the first, a constant inside its ride factor, where the
// third and fourth read a column of their rows, part of the key: 7 joins over 4 tables.
TEST_F(JourneyPrunedLegsTest, sharesOneTablePerFactorAcrossTheLegs) {
    ParameterMap parameters;
    setParameters(470, 500, parameters);

    const auto explain = [this, &parameters](std::string_view stage, std::string& plan) {
        std::string query = "EXPLAIN ";
        query += stage;
        query += " ";
        writePrunedLegs(query, 4);

        Rows rows;
        run(query, &parameters, rows);

        for (const std::vector<std::string>& row : rows) {
            for (const std::string& cell : row) {
                plan += cell;
                plan += "\n";
            }
        }
    };

    const auto countOf = [](std::string_view plan, std::string_view text) {
        size_t count = 0;
        for (size_t position = plan.find(text); position != std::string::npos; position = plan.find(text, position + 1)) {
            count++;
        }
        return count;
    };

    std::string dbPlan;
    explain("(db)", dbPlan);

    std::string nlPlan;
    explain("(nl)", nlPlan);

    EXPECT_EQ(countOf(dbPlan, "db.dependent_join("), 7u) << dbPlan;
    EXPECT_EQ(countOf(nlPlan, "nl.dependent_buffer"), 4u) << nlPlan;
}

// The path of a leg after the first is the path of the leg before joined to the nodes of the
// ride, which its dependent factor keeps by handle: each '+' copies no element, the WHEN and
// the collect move handles, and the record a collect keeps holds the handle
TEST_F(JourneyPrunedLegsTest, namesThePathOfEachLegByHandle) {
    ParameterMap parameters;
    setParameters(470, 500, parameters);

    std::string query = "EXPLAIN (nl) ";
    writePrunedLegs(query, 4);

    const bool joinsEveryList = IRListSettings::joinsEveryList();
    IRListSettings::setJoinsEveryList(false);

    Rows rows;
    run(query, &parameters, rows);
    IRListSettings::setJoinsEveryList(joinsEveryList);
    ASSERT_EQ(rows.size(), 1u);

    const std::string& plan = rows.front().back();
    const auto countOf = [&plan](std::string_view text) {
        size_t count = 0;
        for (size_t position = plan.find(text); position != std::string::npos; position = plan.find(text, position + 1)) {
            count++;
        }
        return count;
    };

    EXPECT_EQ(countOf("nl.join_lists"), 3u) << plan;

    if (IRRecordSettings::keepsCollectedRecords()) {
        EXPECT_GE(countOf("path: !storage.nullable<!storage.list_ref<"), 1u) << plan;
    }
}

// The boarding window of a leg after the first reads the row's departAfter and departBefore
// beside the departure's own times, so it is the condition of the join with the departures of
// the row's station: no filter is left behind any of the three.
TEST_F(JourneyPrunedLegsTest, holdsTheBoardingWindowOfALegAsTheConditionOfItsJoin) {
    ParameterMap parameters;
    setParameters(470, 500, parameters);

    const auto countIn = [this, &parameters](std::string_view stage, std::string_view text) {
        std::string query = "EXPLAIN ";
        query += stage;
        query += " ";
        writePrunedLegs(query, 4);

        Rows rows;
        run(query, &parameters, rows);

        std::string plan;
        for (const std::vector<std::string>& row : rows) {
            for (const std::string& cell : row) {
                plan += cell;
                plan += "\n";
            }
        }

        size_t count = 0;
        for (size_t position = plan.find(text); position != std::string::npos; position = plan.find(text, position + 1)) {
            count++;
        }
        return count;
    };

    EXPECT_EQ(countIn("(db)", ") where({"), 3u);

    // The window compares integers of the departures with the row's own, so each probe tests it
    // before it writes a pair
    EXPECT_EQ(countIn("(nl)", ") where("), 3u);
}
