#pragma once

#include <stddef.h>
#include <stdint.h>

#include <memory>
#include <string>
#include <string_view>

#include "IRTestRows.h"
#include "TuringTest.h"

namespace db {
class Graph;
class ParameterMap;
class QueryInterpreterV3;
}

namespace turing::test {

class TuringTestEnv;

// A rail timetable after a customer's ticketing graph. A service is a chain of MODE calling
// points joined by NEXT, each ARRIVEs at its STATION at its arrival time, and a WED edge runs
// from a station to each calling point boardable there. A FIXED calling point opens a link
// that runs between a start and an end time. Times are minutes after midnight.
class JourneyTest : public TuringTest {
public:
    JourneyTest();
    ~JourneyTest() override;

    void initialize() override;

protected:
    // The customer's leg search, with its two parameters read from variables: a leg boards
    // at o between depart_from and depart_before and alights at one of interchanges, where
    // its service does not run on to the destination d
    static constexpr std::string_view FIND_LEGS =
        "MATCH leg1=(o)-[:WED]->(firstStop:MODE) -[:NEXT * 0..99]-> (lastStop:MODE)-[:ARRIVE]-(inter:STATION) "
        "WHERE inter.crs IN interchanges "
        "AND NOT EXISTS {(lastStop)-[:NEXT|ARRIVE]->{2,20}(d)} "
        "AND CASE WHEN firstStop:FIXED "
        "THEN (depart_before > firstStop.start AND depart_from < firstStop.end) "
        "ELSE depart_before >= firstStop.depart >= depart_from "
        "END ";

    // The columns the customer returns for a leg, with its service and stop named
    static constexpr std::string_view LEG_ROW =
        "firstStop.service AS service, "
        "inter.crs AS stop, "
        "interchanges[coll.indexOf(interchanges, inter.crs) + 1..] AS interchanges, "
        "lastStop.nlc AS nlc, "
        "firstStop.depart AS departure, "
        "coalesce(lastStop.arrive, depart_from) AS arrival, "
        "coalesce(lastStop.arrive, depart_from) + inter.minInterchange AS departAfter, "
        "coalesce(lastStop.arrive, depart_before) + inter.maxInterchange AS departBefore, "
        "inter = d AS arrived ";

    // The rows of LEG_ROW as OTTlist, a list of one map per leg sorted the way the
    // customer's apoc.coll.sortMulti(OTTlist, ['nlc', '^arrival', 'departure']) sorts it.
    // Each row is collected as one list: collect() takes no map yet, and drops nulls.
    static constexpr std::string_view LEGS_AS_A_SORTED_LIST =
        "WITH service, stop, interchanges, nlc, departure, arrival, departAfter, departBefore, arrived "
        "ORDER BY nlc DESC, arrival, departure DESC "
        "WITH collect([service, stop, interchanges, nlc, departure, arrival, departAfter, departBefore, arrived]) AS rows "
        "WITH [r IN rows | {service: r[0], stop: r[1], interchanges: r[2], nlc: r[3], departure: r[4], "
        "arrival: r[5], departAfter: r[6], departBefore: r[7], arrived: r[8]}] AS OTTlist ";

    // The customer's reduce over OTTlist, verbatim: at each location (nlc), a leg is dropped
    // when the leg kept before it leaves no earlier and arrives no later
    static constexpr std::string_view KEEP_UNBEATEN_LEGS =
        "reduce(retain = [OTTlist[0]], i IN range(1, size(OTTlist) - 1) | "
        "CASE "
        "WHEN OTTlist[i].nlc = retain[-1].nlc THEN "
        "CASE "
        "WHEN (OTTlist[i].departure <= retain[-1].departure AND OTTlist[i].arrival >= retain[-1].arrival) THEN retain "
        "WHEN (OTTlist[i].departure = retain[-1].departure AND OTTlist[i].arrival < retain[-1].arrival) THEN retain[..-1] + OTTlist[i] "
        "ELSE retain + OTTlist[i] "
        "END "
        "ELSE retain + OTTlist[i] "
        "END)";

    // Writes the search for the legs from Oxford toward Paddington that board between
    // @param departFrom and @param departBefore, up to FIND_LEGS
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

    void findLegsFromOxford(std::string& query, std::string_view interchanges, int64_t departFrom, int64_t departBefore);

    // Writes the search, the legs as OTTlist and the reduce, leaving the kept legs as OTTlist
    void keepUnbeatenLegsFromOxford(std::string& query);

    void writePrunedLegs(std::string& query, size_t legs);

    static void setParameters(int64_t departFrom, int64_t departBefore, db::ParameterMap& parameters);

    void setChunkSize(size_t chunkSize);

    void expectRows(std::string_view query, const Rows& expected);
    void expectRows(std::string_view query, const db::ParameterMap& parameters, const Rows& expected);
    void expectOrderedRows(std::string_view query, const Rows& expected);
    void expectOrderedRows(std::string_view query, const db::ParameterMap& parameters, const Rows& expected);

    void run(std::string_view query, const db::ParameterMap* parameters, Rows& rows);

private:
    const std::string _graphName {"timetable"};
    std::unique_ptr<TuringTestEnv> _env;
    std::unique_ptr<db::QueryInterpreterV3> _interpreter;

    void buildTimetable(db::Graph* graph);
    void expectSortedRows(std::string_view query, const db::ParameterMap* parameters, const Rows& expected);
    void expectRowsInOrder(std::string_view query, const db::ParameterMap* parameters, const Rows& expected);
};

}
