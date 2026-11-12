#include <gtest/gtest.h>

#include <string>
#include <string_view>

#include "QueryStatus.h"

#include "versioning/ChangeID.h"

#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// simpledb holds nodes 0 to 17, so the first node a change creates is 18. Remy has 4
// outgoing edges.
class EarlierStatementWriteReadTest : public WriteQueryTest {
protected:
    void stageWrite(std::string_view query, const ChangeID& changeID) {
        const QueryStatus status = runWrite(query, changeID);
        ASSERT_TRUE(status.isOk()) << "query: " << query << "\nerror: " << status.getError();
    }
};

TEST_F(EarlierStatementWriteReadTest, scansTheNodeAnEarlierStatementCreated) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (:Rocket {ttl: 3})", changeID);

    expectRows("MATCH (r:Rocket) RETURN count(r)", changeID, {{"1"}});
    expectRows("MATCH (n) RETURN count(n)", changeID, {{"19"}});
}

TEST_F(EarlierStatementWriteReadTest, readsThePropertiesOfTheNodeAnEarlierStatementCreated) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (:Rocket {ttl: 3, name: 'apollo'})", changeID);

    expectRows("MATCH (r:Rocket) RETURN r.ttl, r.name", changeID, {{"3", "apollo"}});
    expectRows("MATCH (r:Rocket {ttl: 3}) RETURN count(r)", changeID, {{"1"}});
    expectRows("MATCH (r:Rocket) WHERE r.ttl > 2 RETURN r.name", changeID, {{"apollo"}});
    expectRows("MATCH (n {name: 'apollo'}) RETURN n.ttl", changeID, {{"3"}});
}

TEST_F(EarlierStatementWriteReadTest, findsTheNodeAnEarlierStatementCreatedByID) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (:Rocket {ttl: 3})", changeID);

    expectRows("MATCH (n) WHERE id(n) = 18 RETURN n.ttl", changeID, {{"3"}});
    expectRows("UNWIND [17, 18] AS i MATCH (n) WHERE id(n) = i RETURN n.name, n.ttl", changeID, {{"Doruk", "null"}, {"null", "3"}});
}

TEST_F(EarlierStatementWriteReadTest, readsTheNodeTheStatementBeforeCreatedAndRead) {
    ChangeID changeID;
    openChange(changeID);

    expectRows("CREATE (:Missile {ttl: 3}) WITH 1 AS one MATCH (m:Missile) RETURN count(m)", changeID, {{"1"}});
    expectRows("MATCH (m:Missile) RETURN count(m)", changeID, {{"1"}});
}

TEST_F(EarlierStatementWriteReadTest, readsTheNodesOfEveryEarlierStatement) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (:Rocket {ttl: 3})", changeID);
    stageWrite("CREATE (:Missile {ttl: 5})", changeID);
    stageWrite("CREATE (:Rocket {ttl: 7})", changeID);

    expectRows("MATCH (r:Rocket) RETURN r.ttl", changeID, {{"3"}, {"7"}});
    expectRows("MATCH (m:Missile) RETURN m.ttl", changeID, {{"5"}});
}

TEST_F(EarlierStatementWriteReadTest, setsThePropertyOfTheNodeAnEarlierStatementCreated) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (:Enemy {health: 13}), (:Bullet), (:Bullet)", changeID);
    stageWrite("COMMIT", changeID);
    stageWrite("CREATE (:Rocket {ttl: 3})", changeID);
    stageWrite("MATCH (r:Rocket) SET r.ttl = r.ttl - 1", changeID);

    expectRows("MATCH (r:Rocket) RETURN r.ttl", changeID, {{"2"}});

    stageWrite("COMMIT", changeID);

    expectRows("MATCH (r:Rocket) RETURN r.ttl", changeID, {{"2"}});

    submit(changeID);

    expectRows("MATCH (r:Rocket) RETURN r.ttl", {{"2"}});
}

TEST_F(EarlierStatementWriteReadTest, setsANewPropertyOnTheNodeAnEarlierStatementCreated) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (:Rocket {ttl: 3})", changeID);
    stageWrite("MATCH (r:Rocket) SET r.fuel = 'hydrogen'", changeID);

    expectRows("MATCH (r:Rocket) RETURN r.ttl, r.fuel", changeID, {{"3", "hydrogen"}});

    submit(changeID);

    expectRows("MATCH (r:Rocket) RETURN r.ttl, r.fuel", {{"3", "hydrogen"}});
}

TEST_F(EarlierStatementWriteReadTest, removesThePropertyOfTheNodeAnEarlierStatementCreated) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (:Rocket {ttl: 3, name: 'apollo'})", changeID);
    stageWrite("MATCH (r:Rocket) REMOVE r.ttl", changeID);

    expectRows("MATCH (r:Rocket) RETURN r.name, r.ttl", changeID, {{"apollo", "null"}});

    submit(changeID);

    expectRows("MATCH (r:Rocket) RETURN r.name, r.ttl", {{"apollo", "null"}});
}

TEST_F(EarlierStatementWriteReadTest, deletesTheNodeAnEarlierStatementCreated) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (:Rocket {ttl: 3}), (:Rocket {ttl: 4})", changeID);
    stageWrite("MATCH (r:Rocket {ttl: 3}) DELETE r", changeID);

    expectRows("MATCH (r:Rocket) RETURN r.ttl", changeID, {{"4"}});

    submit(changeID);

    expectRows("MATCH (r:Rocket) RETURN r.ttl", {{"4"}});
}

TEST_F(EarlierStatementWriteReadTest, createsAnEdgeFromTheNodeAnEarlierStatementCreated) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (:Rocket {ttl: 3})", changeID);
    stageWrite("MATCH (r:Rocket) CREATE (r)-[:FUELS]->(:Tank {litres: 100})", changeID);

    expectRows("MATCH (r:Rocket)-[:FUELS]->(t:Tank) RETURN r.ttl, t.litres", changeID, {{"3", "100"}});

    submit(changeID);

    expectRows("MATCH (r:Rocket)-[:FUELS]->(t:Tank) RETURN r.ttl, t.litres", {{"3", "100"}});
}

TEST_F(EarlierStatementWriteReadTest, scansTheEdgeAnEarlierStatementCreated) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (:Rocket {ttl: 3})-[:HITS {power: 5}]->(:Target {name: 'moon'})", changeID);

    expectRows("MATCH ()-[e:HITS]->() RETURN count(e)", changeID, {{"1"}});
    expectRows("MATCH ()-[e:HITS]->() RETURN e.power", changeID, {{"5"}});
    expectRows("MATCH ()-[e:HITS {power: 5}]->() RETURN count(e)", changeID, {{"1"}});
}

TEST_F(EarlierStatementWriteReadTest, expandsOverTheEdgeAnEarlierStatementCreated) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (:Rocket {ttl: 3})-[:HITS {power: 5}]->(:Target {name: 'moon'})", changeID);

    expectRows("MATCH (r:Rocket)-[:HITS]->(t:Target) RETURN r.ttl, t.name", changeID, {{"3", "moon"}});
    expectRows("MATCH (t:Target)<-[e:HITS]-(r) RETURN r.ttl, e.power", changeID, {{"3", "5"}});
    expectRows("MATCH (r:Rocket)--(x) RETURN x.name", changeID, {{"moon"}});
}

TEST_F(EarlierStatementWriteReadTest, expandsOverTheEdgeAnEarlierStatementCreatedBetweenCommittedNodes) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("MATCH (n:Person {name: 'Remy'}), (m:Person {name: 'Adam'}) CREATE (n)-[:ZAPS]->(m)", changeID);

    expectRows("MATCH (a)-[:ZAPS]->(b) RETURN a.name, b.name", changeID, {{"Remy", "Adam"}});
    expectRows("MATCH (p:Person {name: 'Remy'})-->(x) RETURN count(x)", changeID, {{"5"}});
    expectRows("MATCH (p:Person {name: 'Adam'})<-[:ZAPS]-(x) RETURN x.name", changeID, {{"Remy"}});
}

TEST_F(EarlierStatementWriteReadTest, setsThePropertyOfTheEdgeAnEarlierStatementCreated) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (:Rocket {ttl: 3})-[:HITS {power: 5}]->(:Target {name: 'moon'})", changeID);
    stageWrite("MATCH ()-[e:HITS]->() SET e.power = e.power + 4", changeID);

    expectRows("MATCH ()-[e:HITS]->() RETURN e.power", changeID, {{"9"}});

    submit(changeID);

    expectRows("MATCH ()-[e:HITS]->() RETURN e.power", {{"9"}});
}

TEST_F(EarlierStatementWriteReadTest, deletesTheEdgeAnEarlierStatementCreated) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (:Rocket {ttl: 3})-[:HITS {power: 5}]->(:Target {name: 'moon'})", changeID);
    stageWrite("MATCH ()-[e:HITS]->() DELETE e", changeID);

    expectRows("MATCH ()-[e:HITS]->() RETURN count(e)", changeID, {{"0"}});
    expectRows("MATCH (n) WHERE n:Rocket OR n:Target RETURN count(n)", changeID, {{"2"}});

    submit(changeID);

    expectRows("MATCH ()-[e:HITS]->() RETURN count(e)", {{"0"}});
    expectRows("MATCH (n) WHERE n:Rocket OR n:Target RETURN count(n)", {{"2"}});
}

TEST_F(EarlierStatementWriteReadTest, detachDeletesTheNodeAnEarlierStatementCreatedWithItsEdge) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (:Rocket {ttl: 3})-[:HITS {power: 5}]->(:Target {name: 'moon'})", changeID);
    stageWrite("MATCH (r:Rocket) DETACH DELETE r", changeID);

    expectRows("MATCH (r:Rocket) RETURN count(r)", changeID, {{"0"}});
    expectRows("MATCH ()-[e:HITS]->() RETURN count(e)", changeID, {{"0"}});
    expectRows("MATCH (t:Target) RETURN t.name", changeID, {{"moon"}});

    submit(changeID);

    expectRows("MATCH (r:Rocket) RETURN count(r)", {{"0"}});
    expectRows("MATCH ()-[e:HITS]->() RETURN count(e)", {{"0"}});
    expectRows("MATCH (t:Target) RETURN t.name", {{"moon"}});
}

TEST_F(EarlierStatementWriteReadTest, seedsGraphSAGEWithTheNodeAnEarlierStatementCreated) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (:Rocket {ttl: 3})", changeID);

    expectRows("CALL gnn.graphSAGE([18], [0, 0, 0], 42) YIELD dst_nodes0 RETURN dst_nodes0.ttl", changeID, {{"3"}});
}

TEST_F(EarlierStatementWriteReadTest, scanReadsEarlierStatementsButNotItsOwnWrites) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (:Person {name: 'Early'})", changeID);
    stageWrite("MATCH (p:Person) CREATE (:Person {name: 'Copy'})", changeID);

    expectRows("MATCH (p:Person {name: 'Copy'}) RETURN count(p)", changeID, {{"9"}});
    expectRows("MATCH (p:Person) RETURN count(p)", changeID, {{"18"}});
}

TEST_F(EarlierStatementWriteReadTest, scanDoesNotReadItsOwnWrites) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("MATCH (p:Person) CREATE (:Person {name: 'Copy'})", changeID);

    expectRows("MATCH (p:Person {name: 'Copy'}) RETURN count(p)", changeID, {{"8"}});
}

TEST_F(EarlierStatementWriteReadTest, readsACommittedNodeOnce) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (:Rocket {ttl: 3})-[:HITS]->(:Target)", changeID);
    stageWrite("COMMIT", changeID);
    stageWrite("CREATE (:Rocket {ttl: 4})", changeID);

    expectRows("MATCH (r:Rocket) RETURN r.ttl", changeID, {{"3"}, {"4"}});
    expectRows("MATCH ()-[e:HITS]->() RETURN count(e)", changeID, {{"1"}});
}

TEST_F(EarlierStatementWriteReadTest, readsACommittedEdgeOnce) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (:Rocket {ttl: 3})-[:HITS]->(:Target)", changeID);
    stageWrite("COMMIT", changeID);

    expectRows("MATCH ()-[e:HITS]->() RETURN count(e)", changeID, {{"1"}});
    expectRows("MATCH (r:Rocket) RETURN r.ttl", changeID, {{"3"}});
}

TEST_F(EarlierStatementWriteReadTest, anotherChangeDoesNotReadTheStagedNode) {
    ChangeID writer;
    openChange(writer);
    stageWrite("CREATE (:Rocket {ttl: 3})-[:HITS]->(:Target)", writer);

    ChangeID reader;
    openChange(reader);

    expectRows("MATCH (r:Rocket) RETURN count(r)", reader, {{"0"}});
    expectRows("MATCH ()-[e:HITS]->() RETURN count(e)", reader, {{"0"}});
    expectRows("MATCH (r:Rocket) RETURN count(r)", {{"0"}});
}

TEST_F(EarlierStatementWriteReadTest, walksAVariableLengthPathOverEdgesAnEarlierStatementCreated) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (:Rocket {ttl: 3})-[:HITS]->(:Target {name: 'moon'})-[:HITS]->(:Target {name: 'mars'})", changeID);

    expectRows("MATCH (r:Rocket)-[:HITS*1..2]->(t) RETURN t.name", changeID, {{"moon"}, {"mars"}});
    expectRows("MATCH (r:Rocket)-[:HITS*2..2]->(t) RETURN t.name", changeID, {{"mars"}});
}

TEST_F(EarlierStatementWriteReadTest, walksAVariableLengthPathOverAnEdgeAnEarlierStatementCreatedBetweenCommittedNodes) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("MATCH (n:Person {name: 'Remy'}), (m:Person {name: 'Adam'}) CREATE (n)-[:ZAPS]->(m)", changeID);

    expectRows("MATCH (a:Person {name: 'Adam'})<-[:ZAPS*1..1]-(x) RETURN x.name", changeID, {{"Remy"}});
}

TEST_F(EarlierStatementWriteReadTest, findsTheShortestPathOverEdgesAnEarlierStatementCreated) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (:Rocket {ttl: 3})-[:HITS {w: 1.0}]->(:Target {name: 'moon'})-[:HITS {w: 2.0}]->(:Target {name: 'mars'})", changeID);

    expectRows("MATCH (r:Rocket), (t:Target {name: 'mars'}) SHORTESTPATH(r, t, w, dist, path) RETURN dist", changeID, {{"3.000000"}});
}

TEST_F(EarlierStatementWriteReadTest, edgeScanDoesNotReadItsOwnWrites) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("MATCH (n:Person {name: 'Remy'}), (m:Person {name: 'Adam'}) CREATE (n)-[:ZAPS]->(m)", changeID);
    stageWrite("MATCH (a)-[:ZAPS]->(b) CREATE (a)-[:ZAPS]->(b)", changeID);

    expectRows("MATCH ()-[e:ZAPS]->() RETURN count(e)", changeID, {{"2"}});

    submit(changeID);

    expectRows("MATCH ()-[e:ZAPS]->() RETURN count(e)", {{"2"}});
}

TEST_F(EarlierStatementWriteReadTest, expandDoesNotReadItsOwnWrites) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("MATCH (n:Person {name: 'Remy'}), (m:Person {name: 'Adam'}) CREATE (n)-[:ZAPS]->(m)", changeID);
    stageWrite("MATCH (p:Person {name: 'Remy'})-[:ZAPS]->(b) CREATE (p)-[:ZAPS]->(b)", changeID);

    expectRows("MATCH (p:Person {name: 'Remy'})-[:ZAPS]->(b) RETURN b.name", changeID, {{"Adam"}, {"Adam"}});

    submit(changeID);

    expectRows("MATCH (p:Person {name: 'Remy'})-[:ZAPS]->(b) RETURN b.name", {{"Adam"}, {"Adam"}});
}

TEST_F(EarlierStatementWriteReadTest, mergesThePropertiesOfAMapIntoTheNodeAnEarlierStatementCreated) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (:Rocket {ttl: 3})", changeID);
    stageWrite("MATCH (r:Rocket) SET r += {ttl: 5, fuel: 'hydrogen'}", changeID);

    expectRows("MATCH (r:Rocket) RETURN r.ttl, r.fuel", changeID, {{"5", "hydrogen"}});

    submit(changeID);

    expectRows("MATCH (r:Rocket) RETURN r.ttl, r.fuel", {{"5", "hydrogen"}});
}

TEST_F(EarlierStatementWriteReadTest, refusesToDeleteTheNodeAnEarlierStatementCreatedWithItsEdgeWithoutDetach) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (:Rocket {ttl: 3})-[:HITS]->(:Target {name: 'moon'})", changeID);

    const QueryStatus status = runWrite("MATCH (r:Rocket) DELETE r", changeID);
    EXPECT_FALSE(status.isOk()) << "the DELETE left the Rocket's HITS edge without its start node";
    EXPECT_NE(status.getError().find("DETACH DELETE"), std::string::npos) << "error: " << status.getError();

    expectRows("MATCH (r:Rocket)-[e:HITS]->(t:Target) RETURN r.ttl, t.name", changeID, {{"3", "moon"}});

    submit(changeID);

    expectRows("MATCH (r:Rocket)-[e:HITS]->(t:Target) RETURN r.ttl, t.name", {{"3", "moon"}});
}

TEST_F(EarlierStatementWriteReadTest, optionalMatchReadsTheNodeAndEdgeAnEarlierStatementCreated) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("MATCH (p:Person {name: 'Remy'}) CREATE (p)-[:ZAPS]->(:Rocket {ttl: 3})", changeID);

    expectRows("OPTIONAL MATCH (r:Rocket) RETURN r.ttl", changeID, {{"3"}});
    expectRows("MATCH (p:Person {name: 'Remy'}) OPTIONAL MATCH (p)-[:ZAPS]->(r) RETURN r.ttl", changeID, {{"3"}});
}

TEST_F(EarlierStatementWriteReadTest, subqueriesReadTheNodeAndEdgeAnEarlierStatementCreated) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("MATCH (p:Person {name: 'Remy'}) CREATE (p)-[:ZAPS]->(:Rocket {ttl: 3})", changeID);

    expectRows("MATCH (p:Person {name: 'Remy'}) RETURN COUNT { MATCH (p)-[:ZAPS]->(r:Rocket) }", changeID, {{"1"}});
    expectRows("MATCH (p:Person {name: 'Remy'}) RETURN EXISTS { MATCH (p)-[:ZAPS]->(r:Rocket) }", changeID, {{"true"}});
}

TEST_F(EarlierStatementWriteReadTest, mergeMatchesTheNodeAnEarlierStatementCreated) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (:Rocket {ttl: 3})", changeID);
    stageWrite("MERGE (r:Rocket {ttl: 3})", changeID);

    expectRows("MATCH (r:Rocket) RETURN count(r)", changeID, {{"1"}});

    submit(changeID);

    expectRows("MATCH (r:Rocket) RETURN count(r)", {{"1"}});
}

TEST_F(EarlierStatementWriteReadTest, findsTheNodeTheSameStatementCreatedByID) {
    ChangeID changeID;
    openChange(changeID);

    expectRows("CREATE (:Rocket {ttl: 3}) WITH 1 AS one MATCH (n) WHERE id(n) = 18 RETURN n.ttl", changeID, {{"3"}});
}

TEST_F(EarlierStatementWriteReadTest, doesNotFindTheNodeAnEarlierStatementCreatedAndDeletedByID) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (:Rocket {ttl: 3})", changeID);
    stageWrite("MATCH (r:Rocket) DELETE r", changeID);

    expectRows("MATCH (n) WHERE id(n) = 18 RETURN count(n)", changeID, {{"0"}});
}

TEST_F(EarlierStatementWriteReadTest, walksAVariableLengthPathOverCommittedEdgesAndAnEdgeAnEarlierStatementCreated) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("MATCH (n:Person {name: 'Remy'}), (m:Person {name: 'Adam'}) CREATE (n)-[:ZAPS]->(m)", changeID);

    expectRows("MATCH (a:Person {name: 'Remy'})-[:ZAPS|INTERESTED_IN*2..2]->(x) RETURN x.name", changeID, {{"Bio"}, {"Cooking"}});
    expectRows("MATCH (g {name: 'Ghosts'})-[:KNOWS_WELL|ZAPS*2..2]->(x) RETURN x.name", changeID, {{"Adam"}, {"Adam"}});
}

TEST_F(EarlierStatementWriteReadTest, findsTheShortestPathOverCommittedEdgesAndAnEdgeAnEarlierStatementCreated) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("MATCH (a:Person {name: 'Adam'}) CREATE (a)-[:ZAPS {duration: 5}]->(:Rocket)", changeID);

    expectRows("MATCH (p:Person {name: 'Remy'}), (r:Rocket) SHORTESTPATH(p, r, duration, dist, path) RETURN dist", changeID, {{"25"}});

    stageWrite("MATCH ()-[e:ZAPS]->() SET e.duration = 1", changeID);

    expectRows("MATCH (p:Person {name: 'Remy'}), (r:Rocket) SHORTESTPATH(p, r, duration, dist, path) RETURN dist", changeID, {{"21"}});
}

TEST_F(EarlierStatementWriteReadTest, setsThePropertyOfTheEdgeAnEarlierStatementCreatedBetweenCommittedNodes) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("MATCH (n:Person {name: 'Remy'}), (m:Person {name: 'Adam'}) CREATE (n)-[:ZAPS {power: 5}]->(m)", changeID);
    stageWrite("MATCH ()-[e:ZAPS]->() SET e.power = e.power + 1", changeID);

    expectRows("MATCH ()-[e:ZAPS]->() RETURN e.power", changeID, {{"6"}});

    submit(changeID);

    expectRows("MATCH ()-[e:ZAPS]->() RETURN e.power", {{"6"}});
}

TEST_F(EarlierStatementWriteReadTest, deletesTheEdgeAnEarlierStatementCreatedBetweenCommittedNodes) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("MATCH (n:Person {name: 'Remy'}), (m:Person {name: 'Adam'}) CREATE (n)-[:ZAPS]->(m)", changeID);
    stageWrite("MATCH ()-[e:ZAPS]->() DELETE e", changeID);

    expectRows("MATCH ()-[e:ZAPS]->() RETURN count(e)", changeID, {{"0"}});
    expectRows("MATCH (p:Person {name: 'Remy'})-->(x) RETURN count(x)", changeID, {{"4"}});

    submit(changeID);

    expectRows("MATCH ()-[e:ZAPS]->() RETURN count(e)", {{"0"}});
    expectRows("MATCH (p:Person {name: 'Remy'})-->(x) RETURN count(x)", {{"4"}});
}

TEST_F(EarlierStatementWriteReadTest, readsTheUpdateAndDeletionOfACommittedNode) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (:Enemy {health: 13}), (:Bullet), (:Bullet)", changeID);
    stageWrite("COMMIT", changeID);

    stageWrite("MATCH (e:Enemy) SET e.health = 50", changeID);
    expectRows("MATCH (e:Enemy) RETURN e.health", changeID, {{"50"}});

    stageWrite("MATCH (b:Bullet) WITH b LIMIT 1 DETACH DELETE b", changeID);
    expectRows("MATCH (b:Bullet) RETURN count(b)", changeID, {{"1"}});
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
