#include <string_view>

#include "QueryStatus.h"
#include "versioning/ChangeID.h"

#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

class EdgeOnDeletedNodeTest : public WriteQueryTest {
protected:
    void expectRejected(std::string_view query) {
        expectWriteError(query, "Cannot create an edge on a node this change deleted");
    }
};

TEST_F(EdgeOnDeletedNodeTest, rejectsCreatingAnEdgeFromACreatedNodeDeletedBefore) {
    expectRejected("CREATE (a:Rocket {name: 'a'}) WITH a DELETE a CREATE (a)-[:ORBITS]->(:Moon {name: 'm'})");
}

TEST_F(EdgeOnDeletedNodeTest, rejectsCreatingAnEdgeToACreatedNodeDeletedBefore) {
    expectRejected("CREATE (a:Rocket {name: 'a'}) WITH a DELETE a CREATE (:Moon {name: 'm'})-[:ORBITS]->(a)");
}

TEST_F(EdgeOnDeletedNodeTest, rejectsCreatingAnEdgeFromACommittedNodeDeletedBefore) {
    expectRejected("MATCH (r:Person {name: 'Remy'}) DETACH DELETE r WITH r CREATE (r)-[:ORBITS]->(:Moon {name: 'm'})");
}

TEST_F(EdgeOnDeletedNodeTest, rejectsMergingAnEdgeFromACreatedNodeDeletedBefore) {
    expectRejected("CREATE (a:Rocket {name: 'a'}) WITH a DELETE a MERGE (a)-[:ORBITS]->(:Moon {name: 'm'})");
}

TEST_F(EdgeOnDeletedNodeTest, rejectsMergingAnEdgeFromACommittedNodeDeletedBefore) {
    expectRejected("MATCH (r:Person {name: 'Remy'}) DETACH DELETE r WITH r MERGE (r)-[:ORBITS]->(:Moon {name: 'm'})");
}

TEST_F(EdgeOnDeletedNodeTest, createsAnEdgeOnALiveNodeBesideADeletedOne) {
    ChangeID changeID;
    openChange(changeID);

    const std::string_view query = "CREATE (a:Rocket {name: 'a'}), (b:Rocket {name: 'b'}) WITH a, b DELETE a "
                                   "CREATE (b)-[:ORBITS]->(:Moon {name: 'm'})";
    const QueryStatus status = runWrite(query, changeID);
    ASSERT_TRUE(status.isOk()) << status.getError();

    submit(changeID);

    expectRows("MATCH (x)-[:ORBITS]->(y) RETURN x.name, y.name", {{"b", "m"}});
    expectRows("MATCH (n:Rocket) RETURN n.name", {{"b"}});
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
