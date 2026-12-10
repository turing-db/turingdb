#include <stddef.h>

#include <initializer_list>
#include <optional>
#include <string_view>

#include <gtest/gtest.h>

#include "QueryStatus.h"

#include "Graph.h"
#include "SystemAccessor.h"
#include "SystemManager.h"
#include "metadata/GraphMetadata.h"
#include "metadata/LabelMap.h"
#include "metadata/LabelSet.h"
#include "reader/GraphReader.h"
#include "versioning/ChangeID.h"
#include "versioning/CommitStatistics.h"
#include "versioning/Tombstones.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"

#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

class DeletedPendingEntityTest : public WriteQueryTest {
protected:
    void stageWrite(std::string_view query, const ChangeID& changeID) {
        const QueryStatus status = runWrite(query, changeID);
        ASSERT_TRUE(status.isOk()) << "query: " << query << "\nerror: " << status.getError();
    }

    struct LabelCounts {
        size_t _nodes {0};
        size_t _outEdges {0};
        size_t _inEdges {0};
    };

    void fillLabelSet(const GraphMetadata& metadata,
                      std::initializer_list<std::string_view> names,
                      LabelSet& labels) {
        const LabelMap& labelMap = metadata.labels();
        for (const std::string_view name : names) {
            const std::optional<LabelID> label = labelMap.get(name);
            ASSERT_TRUE(label) << "The graph lacks the label " << name;
            labels.set(*label);
        }
    }

    void countAtHead(std::initializer_list<std::string_view> names, LabelCounts& counts) {
        SystemManager& systemManager = _env->getSystemManager();
        SystemAccessor system = systemManager.accessUnique();
        Graph* graph = system.getGraph(_graphName);
        ASSERT_NE(graph, nullptr);

        const FrozenCommitTx transaction = graph->openTransaction();
        const GraphReader reader = transaction.readGraph();

        LabelSet labels;
        ASSERT_NO_FATAL_FAILURE(fillLabelSet(reader.getMetadata(), names, labels));

        const GraphView view = reader.getView();
        const DataPartSpan parts = view.dataparts();
        const Tombstones& tombstones = view.tombstones();
        CommitStatistics& statistics = view.statistics();

        counts._nodes = statistics.countNodes(parts, tombstones, labels.handle());
        counts._outEdges = statistics.countOutEdges(parts, tombstones, labels.handle());
        counts._inEdges = statistics.countInEdges(parts, tombstones, labels.handle());
    }

    void expectEdgeCountAtHead(std::initializer_list<std::string_view> sourceNames,
                               std::initializer_list<std::string_view> targetNames,
                               size_t edges) {
        SystemManager& systemManager = _env->getSystemManager();
        SystemAccessor system = systemManager.accessUnique();
        Graph* graph = system.getGraph(_graphName);
        ASSERT_NE(graph, nullptr);

        const FrozenCommitTx transaction = graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        const GraphMetadata& metadata = reader.getMetadata();

        LabelSet source;
        ASSERT_NO_FATAL_FAILURE(fillLabelSet(metadata, sourceNames, source));
        LabelSet target;
        ASSERT_NO_FATAL_FAILURE(fillLabelSet(metadata, targetNames, target));

        const GraphView view = reader.getView();
        CommitStatistics& statistics = view.statistics();

        EXPECT_EQ(statistics.countEdges(view.dataparts(), view.tombstones(), source.handle(), target.handle()), edges);
    }

    void expectCountsAtHead(std::initializer_list<std::string_view> names,
                            size_t nodes,
                            size_t outEdges,
                            size_t inEdges) {
        LabelCounts counts;
        ASSERT_NO_FATAL_FAILURE(countAtHead(names, counts));

        EXPECT_EQ(counts._nodes, nodes);
        EXPECT_EQ(counts._outEdges, outEdges);
        EXPECT_EQ(counts._inEdges, inEdges);
    }
};

TEST_F(DeletedPendingEntityTest, deletesTheMiddleNodeOfTwoLabelSets) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (:Rocket {name: 'a'}), (:Moon {name: 'b'}), (:Rocket {name: 'c'})", changeID);
    stageWrite("MATCH (b:Moon) DELETE b", changeID);
    stageWrite("COMMIT", changeID);

    expectRows("MATCH (n:Rocket) RETURN n.name", changeID, {{"a"}, {"c"}});
    expectRows("MATCH (n:Moon) RETURN count(n)", changeID, {{"0"}});
    expectRows("MATCH (n) WHERE n:Rocket OR n:Moon RETURN n.name", changeID, {{"a"}, {"c"}});
    expectRows("MATCH (n) RETURN count(n)", changeID, {{"20"}});
    expectRows("MATCH (n:Moon {name: 'b'}) RETURN count(n)", changeID, {{"0"}});
    expectRows("MATCH (n {name: 'c'}) RETURN n.name", changeID, {{"c"}});

    submit(changeID);

    expectRows("MATCH (n:Rocket) RETURN n.name", {{"a"}, {"c"}});
    expectRows("MATCH (n:Moon) RETURN count(n)", {{"0"}});
    expectRows("MATCH (n) WHERE n:Rocket OR n:Moon RETURN n.name", {{"a"}, {"c"}});
    expectRows("MATCH (n) RETURN count(n)", {{"20"}});
    expectRows("MATCH (n:Moon {name: 'b'}) RETURN count(n)", {{"0"}});
    expectRows("MATCH (n {name: 'c'}) RETURN n.name", {{"c"}});

    expectCountsAtHead({"Rocket"}, 2, 0, 0);
    expectCountsAtHead({"Moon"}, 0, 0, 0);
}

TEST_F(DeletedPendingEntityTest, deletesEveryNodeOfOneLabelSetBetweenTheOthers) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (:Rocket {name: 'a'}), (:Moon {name: 'b'}), (:Rocket {name: 'c'}), "
               "(:Moon {name: 'd'}), (:Rocket {name: 'e'})",
               changeID);
    stageWrite("MATCH (m:Moon) DELETE m", changeID);

    submit(changeID);

    expectRows("MATCH (n:Rocket) RETURN n.name", {{"a"}, {"c"}, {"e"}});
    expectRows("MATCH (n:Moon) RETURN count(n)", {{"0"}});
    expectRows("MATCH (n) WHERE n:Rocket OR n:Moon RETURN n.name", {{"a"}, {"c"}, {"e"}});

    expectCountsAtHead({"Rocket"}, 3, 0, 0);
    expectCountsAtHead({"Moon"}, 0, 0, 0);
}

TEST_F(DeletedPendingEntityTest, keepsTheOtherNodesOfOneLabelSet) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (:Rocket {name: 'a'}), (:Rocket {name: 'b'}), (:Rocket {name: 'c'})", changeID);
    stageWrite("MATCH (b:Rocket {name: 'b'}) DELETE b", changeID);

    submit(changeID);

    expectRows("MATCH (n:Rocket) RETURN n.name", {{"a"}, {"c"}});
    expectCountsAtHead({"Rocket"}, 2, 0, 0);
}

TEST_F(DeletedPendingEntityTest, detachDeletesTheMiddleNodeWithItsPendingEdge) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (a:Rocket {name: 'a'}), (b:Moon {name: 'b'}), (c:Rocket {name: 'c'}), "
               "(b)-[:ORBITS]->(a)",
               changeID);
    stageWrite("MATCH (b:Moon) DETACH DELETE b", changeID);
    stageWrite("COMMIT", changeID);

    expectRows("MATCH (n:Rocket) RETURN n.name", changeID, {{"a"}, {"c"}});
    expectRows("MATCH ()-[e:ORBITS]->() RETURN count(e)", changeID, {{"0"}});

    submit(changeID);

    expectRows("MATCH (n:Rocket) RETURN n.name", {{"a"}, {"c"}});
    expectRows("MATCH (n:Moon) RETURN count(n)", {{"0"}});
    expectRows("MATCH ()-[e:ORBITS]->() RETURN count(e)", {{"0"}});

    expectCountsAtHead({"Rocket"}, 2, 0, 0);
    expectCountsAtHead({"Moon"}, 0, 0, 0);
}

TEST_F(DeletedPendingEntityTest, keepsTheEdgeBetweenNodesAroundADeletedNode) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (a:Rocket {name: 'a'}), (b:Moon {name: 'b'}), (c:Rocket {name: 'c'}), "
               "(c)-[:ORBITS {k: 1}]->(a)",
               changeID);
    stageWrite("MATCH (b:Moon) DELETE b", changeID);

    submit(changeID);

    expectRows("MATCH (x)-[e:ORBITS]->(y) RETURN x.name, e.k, y.name", {{"c", "1", "a"}});
    expectCountsAtHead({"Rocket"}, 2, 1, 1);
}

TEST_F(DeletedPendingEntityTest, keepsTheEdgeBetweenNodesAroundADeletedNodeOfTheSameLabelSet) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (a:Rocket {name: 'a'}), (b:Rocket {name: 'b'}), (c:Rocket {name: 'c'}), "
               "(c)-[:ORBITS {k: 1}]->(a)",
               changeID);
    stageWrite("MATCH (b:Rocket {name: 'b'}) DELETE b", changeID);

    submit(changeID);

    expectRows("MATCH (x)-[e:ORBITS]->(y) RETURN x.name, e.k, y.name", {{"c", "1", "a"}});
    expectCountsAtHead({"Rocket"}, 2, 1, 1);
}

TEST_F(DeletedPendingEntityTest, deletesTheFirstEdgeOfTwoTheSortSwaps) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (a:Rocket {name: 'a'}), (b:Rocket {name: 'b'}), "
               "(b)-[:ORBITS {k: 1}]->(a), (a)-[:ORBITS {k: 2}]->(b)",
               changeID);
    stageWrite("MATCH ()-[e:ORBITS {k: 1}]->() DELETE e", changeID);
    stageWrite("COMMIT", changeID);

    expectRows("MATCH (x)-[e:ORBITS]->(y) RETURN x.name, e.k, y.name", changeID, {{"a", "2", "b"}});

    submit(changeID);

    expectRows("MATCH (x)-[e:ORBITS]->(y) RETURN x.name, e.k, y.name", {{"a", "2", "b"}});
    expectRows("MATCH ()-[e:ORBITS]->() RETURN count(e)", {{"1"}});
    expectCountsAtHead({"Rocket"}, 2, 1, 1);
}

TEST_F(DeletedPendingEntityTest, deletesTheFirstEdgeOfTwoTheSortSwapsBetweenLabelSets) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (a:Rocket {name: 'a'}), (b:Moon {name: 'b'}), "
               "(b)-[:ORBITS {k: 1}]->(a), (a)-[:ORBITS {k: 2}]->(b)",
               changeID);
    stageWrite("MATCH ()-[e:ORBITS {k: 1}]->() DELETE e", changeID);
    stageWrite("COMMIT", changeID);

    expectRows("MATCH (x)-[e:ORBITS]->(y) RETURN x.name, e.k, y.name", changeID, {{"a", "2", "b"}});

    submit(changeID);

    expectRows("MATCH (x)-[e:ORBITS]->(y) RETURN x.name, e.k, y.name", {{"a", "2", "b"}});
    expectRows("MATCH ()-[e:ORBITS]->() RETURN count(e)", {{"1"}});

    expectCountsAtHead({"Rocket"}, 1, 1, 0);
    expectCountsAtHead({"Moon"}, 1, 0, 1);
    expectEdgeCountAtHead({"Moon"}, {"Rocket"}, 0);
    expectEdgeCountAtHead({"Rocket"}, {"Moon"}, 1);
}

TEST_F(DeletedPendingEntityTest, deletesTheEdgeTheNodeSortMovesFirst) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (a:Rocket {name: 'a'}), (b:Moon {name: 'b'}), (c:Rocket {name: 'c'}), "
               "(b)-[:ORBITS {k: 1}]->(a), (c)-[:ORBITS {k: 2}]->(a)",
               changeID);
    stageWrite("MATCH ()-[e:ORBITS {k: 2}]->() DELETE e", changeID);
    stageWrite("COMMIT", changeID);

    expectRows("MATCH (x)-[e:ORBITS]->(y) RETURN x.name, e.k, y.name", changeID, {{"b", "1", "a"}});

    submit(changeID);

    expectRows("MATCH (x)-[e:ORBITS]->(y) RETURN x.name, e.k, y.name", {{"b", "1", "a"}});
    expectRows("MATCH ()-[e:ORBITS]->() RETURN count(e)", {{"1"}});

    expectCountsAtHead({"Rocket"}, 2, 0, 1);
    expectCountsAtHead({"Moon"}, 1, 1, 0);
    expectEdgeCountAtHead({"Moon"}, {"Rocket"}, 1);
    expectEdgeCountAtHead({"Rocket"}, {"Rocket"}, 0);
}

TEST_F(DeletedPendingEntityTest, deletesEveryNodeTheCommitCreates) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (a:Rocket {name: 'a'}), (b:Moon {name: 'b'}), (b)-[:ORBITS]->(a)", changeID);
    stageWrite("MATCH (n) WHERE n:Rocket OR n:Moon DETACH DELETE n", changeID);
    stageWrite("COMMIT", changeID);

    expectRows("MATCH (n) RETURN count(n)", changeID, {{"18"}});

    submit(changeID);

    expectRows("MATCH (n) RETURN count(n)", {{"18"}});
    expectRows("MATCH ()-[e:ORBITS]->() RETURN count(e)", {{"0"}});

    expectCountsAtHead({"Rocket"}, 0, 0, 0);
    expectCountsAtHead({"Moon"}, 0, 0, 0);
}

TEST_F(DeletedPendingEntityTest, updatesACommittedNodeInTheCommitThatDeletesAPendingNode) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (:Rocket {name: 'a'}), (:Moon {name: 'b'}), (:Rocket {name: 'c'})", changeID);
    stageWrite("MATCH (b:Moon) DELETE b", changeID);
    stageWrite("MATCH (r:Person {name: 'Remy'}) SET r.fuel = 7", changeID);
    stageWrite("COMMIT", changeID);
    stageWrite("CREATE (:Rocket {name: 'd'})", changeID);

    submit(changeID);

    expectRows("MATCH (n:Rocket) RETURN n.name", {{"a"}, {"c"}, {"d"}});
    expectRows("MATCH (n) WHERE n.fuel IS NOT NULL RETURN n.name, n.fuel", {{"Remy", "7"}});
    expectRows("MATCH (n) RETURN count(n)", {{"21"}});

    expectCountsAtHead({"Rocket"}, 3, 0, 0);
    expectCountsAtHead({"Moon"}, 0, 0, 0);
}

TEST_F(DeletedPendingEntityTest, deletesTheFirstEdgeOfTwoBetweenCommittedNodes) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("MATCH (r:Person {name: 'Remy'}), (a:Person {name: 'Adam'}) "
               "CREATE (a)-[:ZAPS {k: 1}]->(r), (r)-[:ZAPS {k: 2}]->(a)",
               changeID);
    stageWrite("MATCH ()-[e:ZAPS {k: 1}]->() DELETE e", changeID);

    submit(changeID);

    expectRows("MATCH (x)-[e:ZAPS]->(y) RETURN x.name, e.k, y.name", {{"Remy", "2", "Adam"}});
}

TEST_F(DeletedPendingEntityTest, deletesTheMiddleNodeInTheSecondCommitOfTheChange) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (:Rocket {name: 'first'})", changeID);
    stageWrite("COMMIT", changeID);
    stageWrite("CREATE (:Rocket {name: 'a'}), (:Moon {name: 'b'}), (:Rocket {name: 'c'})", changeID);
    stageWrite("MATCH (b:Moon) DELETE b", changeID);
    stageWrite("COMMIT", changeID);

    expectRows("MATCH (n:Rocket) RETURN n.name", changeID, {{"first"}, {"a"}, {"c"}});

    submit(changeID);

    expectRows("MATCH (n:Rocket) RETURN n.name", {{"first"}, {"a"}, {"c"}});
    expectRows("MATCH (n:Moon) RETURN count(n)", {{"0"}});
    expectCountsAtHead({"Rocket"}, 3, 0, 0);
}

TEST_F(DeletedPendingEntityTest, keepsTheDeletedNodeGoneAcrossARebase) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (:Rocket {name: 'a'}), (:Moon {name: 'b'}), (:Rocket {name: 'c'})", changeID);
    stageWrite("MATCH (b:Moon) DELETE b", changeID);
    stageWrite("COMMIT", changeID);

    applyWrite("CREATE (:Planet {name: 'p'})");

    submit(changeID);

    expectRows("MATCH (n:Rocket) RETURN n.name", {{"a"}, {"c"}});
    expectRows("MATCH (n:Moon) RETURN count(n)", {{"0"}});
    expectRows("MATCH (n:Planet) RETURN n.name", {{"p"}});
    expectRows("MATCH (n) RETURN count(n)", {{"21"}});

    expectCountsAtHead({"Rocket"}, 2, 0, 0);
    expectCountsAtHead({"Moon"}, 0, 0, 0);
}

TEST_F(DeletedPendingEntityTest, keepsTheDeletedEdgeGoneAcrossARebase) {
    ChangeID changeID;
    openChange(changeID);

    stageWrite("CREATE (a:Rocket {name: 'a'}), (b:Moon {name: 'b'}), "
               "(b)-[:ORBITS {k: 1}]->(a), (a)-[:ORBITS {k: 2}]->(b)",
               changeID);
    stageWrite("MATCH ()-[e:ORBITS {k: 1}]->() DELETE e", changeID);
    stageWrite("COMMIT", changeID);

    applyWrite("MATCH (r:Person {name: 'Remy'}), (a:Person {name: 'Adam'}) CREATE (r)-[:ZAPS]->(a)");

    submit(changeID);

    expectRows("MATCH (x)-[e:ORBITS]->(y) RETURN x.name, e.k, y.name", {{"a", "2", "b"}});
    expectRows("MATCH ()-[e:ORBITS]->() RETURN count(e)", {{"1"}});
    expectRows("MATCH (x)-[:ZAPS]->(y) RETURN x.name, y.name", {{"Remy", "Adam"}});

    expectCountsAtHead({"Rocket"}, 1, 1, 0);
    expectCountsAtHead({"Moon"}, 1, 0, 1);
    expectEdgeCountAtHead({"Moon"}, {"Rocket"}, 0);
    expectEdgeCountAtHead({"Rocket"}, {"Moon"}, 1);
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
