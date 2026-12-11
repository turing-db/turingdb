#include <gtest/gtest.h>

#include <string>
#include <string_view>
#include <vector>

#include "CallV3Test.h"
#include "StringRowSink.h"

using namespace turing::test;

namespace {

// reroot_pattern_at_cheapest_node moves a pattern's start only when another start costs 1.3
// times less. A walk started at the 4000 Reactions also reads their Complex edges, so it costs
// more than 1.3 times the walk from the 400 Entities. With 400 Entities a side, the rerooted factors
// still make more than 100,000 pairs, so fuse_hash_join still makes a hash join of them.
constexpr std::string_view JOIN_QUERY = "MATCH (r:Reaction)-[i:input]->(a:Entity), (s:Reaction)-[o:output]->(b:Entity) "
                                        "WHERE i.stoichiometry = o.stoichiometry AND i.stoichiometry > 10 "
                                        "RETURN count(*)";

constexpr std::string_view PATTERN_QUERY = "MATCH (r:Reaction)-[i:input]->(a:Entity) "
                                           "WHERE i.stoichiometry > 10 "
                                           "RETURN count(*)";

constexpr std::string_view KEYED_START_QUERY = "MATCH (x:Complex {k: 7}), (r:Reaction)-[i:input]->(a:Entity) "
                                               "WHERE r.k = x.k "
                                               "RETURN count(*)";

}

class RerootJoinFactorTest : public CallV3Test {
protected:
    void initialize() override {
        CallV3Test::initialize();

        runWrite("UNWIND range(0, 399) AS k CREATE (:Entity {k: k})");
        runWrite("UNWIND range(0, 399) AS k CREATE (:Complex {k: k})");
        runWrite("UNWIND range(0, 3999) AS k CREATE (:Reaction {k: k})");

        for (const std::string_view next : {"r.k", "r.k + 1"}) {
            const std::string target = "(" + std::string(next) + ") % 400";

            runWrite("MATCH (r:Reaction), (c:Complex) WHERE c.k = " + target + " "
                     "CREATE (r)-[:input {stoichiometry: 0}]->(c), (r)-[:output {stoichiometry: 0}]->(c)");
            runWrite("MATCH (r:Reaction), (e:Entity) WHERE e.k = " + target + " "
                     "CREATE (r)-[:input {stoichiometry: r.k % 30}]->(e), (r)-[:output {stoichiometry: r.k % 30}]->(e)");
        }
    }

    void dbProgramOf(std::string_view query, std::string& program) {
        StringRowSink sink;
        runQuery(std::string("EXPLAIN (db) ") + std::string(query), sink);

        ASSERT_EQ(sink.getRows().size(), 1u);
        program = sink.getRows().front().back();
    }

    void expectCount(std::string_view query, std::string_view count) {
        StringRowSink sink;
        runQuery(query, sink);

        const std::vector<StringRowSink::Row> expected {{std::string(count)}};
        EXPECT_EQ(sink.getRows(), expected);
    }
};

TEST_F(RerootJoinFactorTest, bothHashJoinFactorsStartAtTheEntities) {
    std::string program;
    dbProgramOf(JOIN_QUERY, program);

    EXPECT_NE(program.find("db.hash_join"), std::string::npos) << program;
    EXPECT_EQ(program.find("db.scan_nodes_by_label([\"Reaction\"])"), std::string::npos) << program;

    // 19 stoichiometries above 10, each on 266 input and 266 output edges to an Entity
    expectCount(JOIN_QUERY, "1344364");
}

TEST_F(RerootJoinFactorTest, thePatternAloneStartsAtTheEntities) {
    std::string program;
    dbProgramOf(PATTERN_QUERY, program);

    EXPECT_EQ(program.find("db.scan_nodes_by_label([\"Reaction\"])"), std::string::npos) << program;

    expectCount(PATTERN_QUERY, "5054");
}

TEST_F(RerootJoinFactorTest, aJoinOnTheStartCrossesBeforeTheHop) {
    std::string program;
    dbProgramOf(KEYED_START_QUERY, program);

    const size_t joinEnd = program.find("} on");
    const size_t hop = program.find("db.get_out_edges");
    ASSERT_NE(joinEnd, std::string::npos) << program;
    ASSERT_NE(hop, std::string::npos) << program;
    EXPECT_GT(hop, joinEnd) << program;

    expectCount(KEYED_START_QUERY, "2");
}

// From the 5 Complexes, the walk joining the 260 Pathways before its hops costs least in all,
// yet only 1.19 times less than the walk as written. The one joining after its hops walks
// 1.38 times less before the join, so it is the walk to start at the Complexes with.
class RerootPartwayJoinTest : public CallV3Test {
protected:
    void initialize() override {
        CallV3Test::initialize();

        runWrite("UNWIND range(0, 19) AS k CREATE (:Reaction {k: k})");
        runWrite("UNWIND range(0, 24) AS k CREATE (:Entity {k: k})");
        runWrite("UNWIND range(0, 4) AS k CREATE (:Complex {k: k})");
        runWrite("UNWIND range(0, 259) AS k CREATE (:Pathway {k: k})");
        runWrite("MATCH (r:Reaction), (e:Entity) WHERE (e.k * 7 + r.k) % 20 < 2 CREATE (r)-[:input]->(e)");
        runWrite("MATCH (e:Entity), (c:Complex) WHERE (e.k * 3 + c.k) % 5 = 0 CREATE (e)-[:part_of]->(c)");
    }
};

TEST_F(RerootPartwayJoinTest, aWalkJoiningPartwayDoesNotHideACheaperWalk) {
    constexpr std::string_view query = "MATCH (r:Reaction)-[:input]->(e:Entity)-[:part_of]->(c:Complex), (p:Pathway) "
                                       "WHERE c.k = p.k "
                                       "RETURN count(*)";

    StringRowSink plan;
    runQuery(std::string("EXPLAIN (db) ") + std::string(query), plan);
    ASSERT_EQ(plan.getRows().size(), 1u);

    const std::string& program = plan.getRows().front().back();
    EXPECT_EQ(program.find("db.scan_nodes_by_label([\"Reaction\"])"), std::string::npos) << program;
    EXPECT_NE(program.find("db.scan_nodes_by_label([\"Complex\"])"), std::string::npos) << program;

    // 50 input edges, each reaching one Complex, whose k one Pathway shares
    StringRowSink count;
    runQuery(query, count);

    const std::vector<StringRowSink::Row> expected {{"50"}};
    EXPECT_EQ(count.getRows(), expected);
}
