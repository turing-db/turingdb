#include <gtest/gtest.h>

#include <stddef.h>

#include <array>
#include <memory>
#include <optional>
#include <string_view>
#include <vector>

#include "Graph.h"
#include "JobSystem.h"
#include "datapart/DegreeProducts.h"
#include "datapart/EdgeRecord.h"
#include "metadata/EdgeBranchingCache.h"
#include "metadata/GraphMetadata.h"
#include "metadata/LabelSet.h"
#include "metadata/LabelSetHandle.h"
#include "reader/GraphReader.h"
#include "versioning/Change.h"
#include "versioning/CommitBuilder.h"
#include "versioning/CommitStatistics.h"
#include "versioning/CommitWriteBuffer.h"
#include "versioning/Tombstones.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"
#include "writers/DataPartBuilder.h"
#include "writers/GraphWriter.h"
#include "writers/MetadataBuilder.h"

#include "GraphTestUtils.h"
#include "SimpleGraph.h"
#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

struct EndpointCounts {
    size_t _out {0};
    size_t _in {0};
};

EndpointCounts countEndpointsOneByOne(const GraphReader& reader, const LabelSet& labels) {
    EndpointCounts counts;
    for (const EdgeRecord& edge : reader.scanOutEdges()) {
        if (reader.edgeIsDeleted(edge._edgeID)) {
            continue;
        }

        if (reader.getNodeLabelSet(edge._nodeID).hasAtLeastLabels(labels.handle())) {
            counts._out++;
        }

        if (reader.getNodeLabelSet(edge._otherID).hasAtLeastLabels(labels.handle())) {
            counts._in++;
        }
    }

    return counts;
}

void expectStatisticsMatchTheGraph(const GraphReader& reader) {
    const GraphView view = reader.getView();
    const DataPartSpan parts = view.dataparts();
    const Tombstones& tombstones = view.tombstones();
    CommitStatistics& statistics = view.statistics();

    std::vector<LabelSet> labelSets;
    collectLabelSets(reader.getMetadata(), labelSets);

    for (const LabelSet& labels : labelSets) {
        const EndpointCounts endpoints = countEndpointsOneByOne(reader, labels);

        EXPECT_EQ(statistics.countNodes(parts, tombstones, labels.handle()),
                  reader.getNodeCountMatchingLabelset(labels.handle()));
        EXPECT_EQ(statistics.countOutEdges(parts, tombstones, labels.handle()), endpoints._out);
        EXPECT_EQ(statistics.countInEdges(parts, tombstones, labels.handle()), endpoints._in);
    }
}

void expectStatisticsMatchAFreshSum(const GraphView& view) {
    const DataPartSpan parts = view.dataparts();
    const Tombstones& tombstones = view.tombstones();

    CommitStatisticsCounts cached;
    view.statistics().getCounts(parts, tombstones, cached);

    CommitStatistics freshStatistics;
    CommitStatisticsCounts fresh;
    freshStatistics.getCounts(parts, tombstones, fresh);

    ASSERT_EQ(cached._nodeCounts.size(), fresh._nodeCounts.size());
    for (size_t index = 0; index < fresh._nodeCounts.size(); index++) {
        const LabelSetCount& cachedCount = cached._nodeCounts[index];
        const LabelSetCount& freshCount = fresh._nodeCounts[index];
        EXPECT_EQ(cachedCount._labelSet, freshCount._labelSet);
        EXPECT_EQ(cachedCount._count, freshCount._count);
    }

    ASSERT_EQ(cached._edgeCounts.size(), fresh._edgeCounts.size());
    for (size_t index = 0; index < fresh._edgeCounts.size(); index++) {
        const EdgeCount& cachedCount = cached._edgeCounts[index];
        const EdgeCount& freshCount = fresh._edgeCounts[index];
        EXPECT_EQ(cachedCount._edgeTypeID, freshCount._edgeTypeID);
        EXPECT_EQ(cachedCount._sourceLabelSet, freshCount._sourceLabelSet);
        EXPECT_EQ(cachedCount._targetLabelSet, freshCount._targetLabelSet);
        EXPECT_EQ(cachedCount._count, freshCount._count);
    }

    ASSERT_EQ(cached._degreeProducts.size(), fresh._degreeProducts.size());
    for (size_t index = 0; index < fresh._degreeProducts.size(); index++) {
        const DegreeProduct& cachedProduct = cached._degreeProducts[index];
        const DegreeProduct& freshProduct = fresh._degreeProducts[index];
        EXPECT_EQ(cachedProduct._labelSet, freshProduct._labelSet);
        EXPECT_EQ(cachedProduct._first._edgeTypeID, freshProduct._first._edgeTypeID);
        EXPECT_EQ(cachedProduct._first._isOut, freshProduct._first._isOut);
        EXPECT_EQ(cachedProduct._second._edgeTypeID, freshProduct._second._edgeTypeID);
        EXPECT_EQ(cachedProduct._second._isOut, freshProduct._second._isOut);
        EXPECT_EQ(cachedProduct._sum, freshProduct._sum);
    }
}

}

class CommitStatisticsTest : public TuringTest {
protected:
    void initialize() override {
        _jobSystem = std::make_unique<JobSystem>();
        _jobSystem->init();

        _graph = Graph::create();
        SimpleGraph::createSimpleGraph(_graph.get());
    }

    void terminate() override {
        _jobSystem->terminate();
    }

    LabelSet labelSetOf(const GraphReader& reader, std::initializer_list<std::string_view> names) {
        const GraphMetadata& metadata = reader.getMetadata();

        LabelSet labels;
        for (const std::string_view name : names) {
            const std::optional<LabelID> label = metadata.labels().get(name);
            if (!label) {
                ADD_FAILURE() << "The graph lacks the label " << name;
                continue;
            }

            labels.set(*label);
        }

        return labels;
    }

    size_t countMainParts() {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();

        return reader.getView().dataparts().size();
    }

    void submitOrbit() {
        GraphWriter writer(_graph.get(), _jobSystem.get());
        const NodeID astronaut = writer.addNode({"Astronaut"});
        const NodeID planet = writer.addNode({"Planet"});
        writer.addEdge("ORBITS", astronaut, planet);
        ASSERT_TRUE(writer.submit());
    }

    void replaceMainParts(size_t partCount) {
        ASSERT_TRUE(_graph->mergeDataParts(*_jobSystem));
        ASSERT_EQ(countMainParts(), 1u);

        for (size_t part = 1; part < partCount; part++) {
            ASSERT_NO_FATAL_FAILURE(submitOrbit());
        }

        ASSERT_EQ(countMainParts(), partCount);
    }

    void commitRockets(Change& change, NodeID& first, NodeID& second) {
        CommitBuilder* tip = change.access().getTip();
        MetadataBuilder& metadata = tip->metadata();

        LabelSet rocket;
        rocket.set(metadata.getOrCreateLabel("Rocket"));
        const EdgeTypeID docksWith = metadata.getOrCreateEdgeType("DOCKS_WITH");

        DataPartBuilder& builder = tip->getCurrentBuilder();
        first = builder.addNode(rocket);
        second = builder.addNode(rocket);
        builder.addEdge(docksWith, first, second);

        ASSERT_TRUE(change.access().commit(*_jobSystem));
    }

    std::unique_ptr<JobSystem> _jobSystem;
    std::unique_ptr<Graph> _graph;

    static constexpr NodeID REMY {0};
    static constexpr NodeID ADAM {1};
    static constexpr NodeID GHOSTS {6};
};

TEST_F(CommitStatisticsTest, countsTheNodesAndEndpointsOfSimpleDB) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();

    expectStatisticsMatchTheGraph(reader);
}

TEST_F(CommitStatisticsTest, sumsEveryStoredLabelSetHoldingTheLabels) {
    GraphWriter writer(_graph.get(), _jobSystem.get());
    const NodeID neil = writer.addNode({"Person", "Astronaut"});
    const NodeID yuri = writer.addNode({"Astronaut"});
    writer.addEdge("KNOWS_WELL", neil, REMY);
    writer.addEdge("KNOWS_WELL", yuri, neil);
    ASSERT_TRUE(writer.submit());

    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const GraphView view = reader.getView();
    const DataPartSpan parts = view.dataparts();
    const Tombstones& tombstones = view.tombstones();
    CommitStatistics& statistics = view.statistics();

    const LabelSet persons = labelSetOf(reader, {"Person"});
    const LabelSet astronauts = labelSetOf(reader, {"Astronaut"});
    const LabelSet personAstronauts = labelSetOf(reader, {"Person", "Astronaut"});

    EXPECT_EQ(statistics.countNodes(parts, tombstones, persons.handle()), 9u);
    EXPECT_EQ(statistics.countNodes(parts, tombstones, astronauts.handle()), 2u);
    EXPECT_EQ(statistics.countNodes(parts, tombstones, personAstronauts.handle()), 1u);
    EXPECT_EQ(statistics.countOutEdges(parts, tombstones, astronauts.handle()), 2u);
    EXPECT_EQ(statistics.countInEdges(parts, tombstones, astronauts.handle()), 1u);

    expectStatisticsMatchTheGraph(reader);
}

TEST_F(CommitStatisticsTest, leavesOutTheNodesAndEdgesATombstoneDeletes) {
    GraphWriter writer(_graph.get(), _jobSystem.get());
    const NodeID chess = writer.addNode({"Interest"});
    const NodeID bob = writer.addNode({"Person", "Founder"});
    writer.addEdge("INTERESTED_IN", bob, chess);
    writer.addEdge("KNOWS_WELL", bob, REMY);
    writer.addEdge("KNOWS_WELL", GHOSTS, bob);
    ASSERT_TRUE(writer.submit());

    EdgeID adamRemy;
    {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        adamRemy = findEdge(reader, ADAM, REMY);
    }

    ASSERT_TRUE(adamRemy.isValid());

    writer.deleteNode(bob);
    writer.deleteNode(GHOSTS);
    writer.deleteEdge(adamRemy);
    ASSERT_TRUE(writer.submit());

    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    ASSERT_TRUE(reader.nodeIsDeleted(bob));
    ASSERT_TRUE(reader.edgeIsDeleted(adamRemy));

    expectStatisticsMatchTheGraph(reader);
}

TEST_F(CommitStatisticsTest, sumsAgainOnceTheCommitHoldsMoreDeletedNodes) {
    GraphWriter writer(_graph.get(), _jobSystem.get());
    const NodeID loner = writer.addNode({"Person"});
    ASSERT_TRUE(writer.submit());

    writer.deleteNode(loner);
    ASSERT_TRUE(writer.submit());

    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const GraphView view = reader.getView();
    const DataPartSpan parts = view.dataparts();
    const Tombstones& tombstones = view.tombstones();
    ASSERT_EQ(tombstones.numNodes(), 1u);
    ASSERT_EQ(tombstones.numEdges(), 0u);

    const LabelSet persons = labelSetOf(reader, {"Person"});
    const size_t livePersons = reader.getNodeCountMatchingLabelset(persons.handle());

    const Tombstones noTombstones;
    CommitStatistics statistics;
    EXPECT_EQ(statistics.countNodes(parts, noTombstones, persons.handle()), livePersons + 1);
    EXPECT_EQ(statistics.countNodes(parts, tombstones, persons.handle()), livePersons);
}

TEST_F(CommitStatisticsTest, countsEveryNodeAndEdgeUnderNoLabelThroughDeletes) {
    GraphWriter writer(_graph.get(), _jobSystem.get());
    const NodeID bob = writer.addNode({"Person", "Founder"});
    writer.addEdge("KNOWS_WELL", bob, REMY);
    writer.addEdge("KNOWS_WELL", GHOSTS, bob);
    ASSERT_TRUE(writer.submit());

    EdgeID adamRemy;
    {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        adamRemy = findEdge(reader, ADAM, REMY);
    }

    ASSERT_TRUE(adamRemy.isValid());

    writer.deleteNode(bob);
    writer.deleteEdge(adamRemy);
    ASSERT_TRUE(writer.submit());

    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const GraphView view = reader.getView();
    const DataPartSpan parts = view.dataparts();
    const Tombstones& tombstones = view.tombstones();
    CommitStatistics& statistics = view.statistics();

    size_t liveEdges = 0;
    size_t storedEdges = 0;
    for (const EdgeRecord& edge : reader.scanOutEdges()) {
        storedEdges++;
        if (!reader.edgeIsDeleted(edge._edgeID)) {
            liveEdges++;
        }
    }

    const LabelSet noLabel;
    const size_t liveNodes = reader.getNodeCountMatchingLabelset(noLabel.handle());
    ASSERT_EQ(storedEdges, liveEdges + 3);

    EXPECT_EQ(statistics.countNodes(parts, tombstones, noLabel.handle()), liveNodes);
    EXPECT_EQ(statistics.countEdges(parts, tombstones, noLabel.handle(), noLabel.handle()), liveEdges);

    const Tombstones noTombstones;
    CommitStatistics beforeTheDeletes;
    EXPECT_EQ(beforeTheDeletes.countNodes(parts, noTombstones, noLabel.handle()), liveNodes + 1);
    EXPECT_EQ(beforeTheDeletes.countEdges(parts, noTombstones, noLabel.handle(), noLabel.handle()), storedEdges);

    CommitStatisticsCounts counts;
    statistics.getCounts(parts, tombstones, counts);

    CommitStatistics loaded;
    loaded.load(counts);
    EXPECT_EQ(loaded.countNodes(DataPartSpan {}, noTombstones, noLabel.handle()), liveNodes);
    EXPECT_EQ(loaded.countEdges(DataPartSpan {}, noTombstones, noLabel.handle(), noLabel.handle()), liveEdges);
}

TEST_F(CommitStatisticsTest, sumsAgainOnceTheCommitGainsAPart) {
    std::unique_ptr<Change> change = _graph->newChange();
    const GraphView firstCommit = change->access().viewGraph();
    const size_t partsBeforeCommit = firstCommit.dataparts().size();
    expectStatisticsMatchTheGraph(firstCommit.read());

    NodeID first;
    NodeID second;
    ASSERT_NO_FATAL_FAILURE(commitRockets(*change, first, second));

    const GraphReader reader = firstCommit.read();
    const DataPartSpan parts = firstCommit.dataparts();
    const Tombstones& tombstones = firstCommit.tombstones();
    ASSERT_EQ(parts.size(), partsBeforeCommit + 1);

    const LabelSet rockets = labelSetOf(reader, {"Rocket"});
    CommitStatistics& statistics = firstCommit.statistics();
    EXPECT_EQ(statistics.countNodes(parts, tombstones, rockets.handle()), 2u);
    EXPECT_EQ(statistics.countOutEdges(parts, tombstones, rockets.handle()), 1u);

    expectStatisticsMatchTheGraph(reader);
}

TEST_F(CommitStatisticsTest, sumsAgainAfterARebaseKeepsThePartCount) {
    ASSERT_NO_FATAL_FAILURE(submitOrbit());
    const size_t mainPartsAtBranch = countMainParts();
    ASSERT_GE(mainPartsAtBranch, 2u);

    std::unique_ptr<Change> change = _graph->newChange();
    NodeID first;
    NodeID second;
    ASSERT_NO_FATAL_FAILURE(commitRockets(*change, first, second));

    const GraphView tipBeforeRebase = change->access().viewGraph();
    const size_t partsBeforeRebase = tipBeforeRebase.dataparts().size();
    const Tombstones& tombstonesBeforeRebase = tipBeforeRebase.tombstones();
    ASSERT_EQ(tombstonesBeforeRebase.numNodes(), 0u);
    ASSERT_EQ(tombstonesBeforeRebase.numEdges(), 0u);
    expectStatisticsMatchTheGraph(tipBeforeRebase.read());

    ASSERT_NO_FATAL_FAILURE(replaceMainParts(mainPartsAtBranch));
    ASSERT_TRUE(change->access().submit(*_jobSystem));

    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const GraphView view = reader.getView();
    const DataPartSpan parts = view.dataparts();
    const Tombstones& tombstones = view.tombstones();
    ASSERT_EQ(parts.size(), partsBeforeRebase);
    ASSERT_EQ(tombstones.numNodes(), 0u);
    ASSERT_EQ(tombstones.numEdges(), 0u);

    const LabelSet astronauts = labelSetOf(reader, {"Astronaut"});
    const size_t astronautCount = reader.getNodeCountMatchingLabelset(astronauts.handle());
    ASSERT_EQ(astronautCount, mainPartsAtBranch);

    const LabelSet planets = labelSetOf(reader, {"Planet"});
    const std::optional<EdgeTypeID> orbits = reader.getMetadata().edgeTypes().get("ORBITS");
    ASSERT_TRUE(orbits);

    CommitStatistics& statistics = view.statistics();
    EXPECT_EQ(statistics.countNodes(parts, tombstones, astronauts.handle()), astronautCount);
    EXPECT_EQ(statistics.countOutEdges(parts, tombstones, astronauts.handle()), astronautCount);
    EXPECT_EQ(statistics.countEdges(parts, tombstones, astronauts.handle(), *orbits, planets.handle()), astronautCount);

    expectStatisticsMatchTheGraph(reader);
    expectStatisticsMatchAFreshSum(view);
}

TEST_F(CommitStatisticsTest, sumsAgainAfterARebaseRenumbersTheTombstones) {
    ASSERT_NO_FATAL_FAILURE(submitOrbit());
    const size_t mainPartsAtBranch = countMainParts();
    ASSERT_GE(mainPartsAtBranch, 2u);

    std::unique_ptr<Change> change = _graph->newChange();
    NodeID first;
    NodeID second;
    ASSERT_NO_FATAL_FAILURE(commitRockets(*change, first, second));

    {
        CommitBuilder* tip = change->access().getTip();
        CommitWriteBuffer& writeBuffer = tip->writeBuffer();
        writeBuffer.addDeletedNode(second);
        writeBuffer.addHangingEdges(tip->viewGraph());
    }

    ASSERT_TRUE(change->access().commit(*_jobSystem));

    const GraphView tipBeforeRebase = change->access().viewGraph();
    const size_t partsBeforeRebase = tipBeforeRebase.dataparts().size();
    const Tombstones& tombstonesBeforeRebase = tipBeforeRebase.tombstones();
    ASSERT_EQ(tombstonesBeforeRebase.numNodes(), 1u);
    ASSERT_EQ(tombstonesBeforeRebase.numEdges(), 1u);
    expectStatisticsMatchTheGraph(tipBeforeRebase.read());

    ASSERT_NO_FATAL_FAILURE(replaceMainParts(mainPartsAtBranch));
    ASSERT_TRUE(change->access().submit(*_jobSystem));

    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const GraphView view = reader.getView();
    const DataPartSpan parts = view.dataparts();
    const Tombstones& tombstones = view.tombstones();
    ASSERT_EQ(parts.size(), partsBeforeRebase);
    ASSERT_EQ(tombstones.numNodes(), 1u);
    ASSERT_EQ(tombstones.numEdges(), 1u);

    const LabelSet rockets = labelSetOf(reader, {"Rocket"});
    const LabelSet astronauts = labelSetOf(reader, {"Astronaut"});
    CommitStatistics& statistics = view.statistics();
    EXPECT_EQ(statistics.countNodes(parts, tombstones, rockets.handle()), 1u);
    EXPECT_EQ(statistics.countOutEdges(parts, tombstones, rockets.handle()), 0u);
    EXPECT_EQ(statistics.countNodes(parts, tombstones, astronauts.handle()), mainPartsAtBranch);

    expectStatisticsMatchTheGraph(reader);
    expectStatisticsMatchAFreshSum(view);
}

TEST_F(CommitStatisticsTest, forgetsTheBranchingsAfterARebaseKeepsTheAllocatedCounts) {
    GraphWriter writer(_graph.get(), _jobSystem.get());
    const NodeID astronaut = writer.addNode({"Astronaut"});
    const NodeID planet = writer.addNode({"Planet"});
    const EdgeRecord orbit = writer.addEdge("ORBITS", astronaut, planet);
    ASSERT_TRUE(writer.submit());

    std::unique_ptr<Change> change = _graph->newChange();
    NodeID first;
    NodeID second;
    ASSERT_NO_FATAL_FAILURE(commitRockets(*change, first, second));

    const GraphView tipBeforeRebase = change->access().viewGraph();
    const GraphReader readerBeforeRebase = tipBeforeRebase.read();
    const size_t nodeCount = readerBeforeRebase.getTotalNodesAllocated();
    const size_t edgeCount = readerBeforeRebase.getTotalEdgesAllocated();
    const std::array<EdgeTypeID, 1> orbitTypes {orbit._edgeTypeID};
    const EdgeBranching measured {._fanOut = 1.0, ._supportNodes = 1.0};
    tipBeforeRebase.branchingCache().store(PathExplorationDir::FORWARD, orbitTypes, nodeCount, edgeCount, measured);

    GraphWriter deleter(_graph.get(), _jobSystem.get());
    deleter.deleteEdge(orbit._edgeID);
    ASSERT_TRUE(deleter.submit());

    ASSERT_TRUE(change->access().submit(*_jobSystem));

    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const GraphView view = reader.getView();
    ASSERT_EQ(reader.getTotalNodesAllocated(), nodeCount);
    ASSERT_EQ(reader.getTotalEdgesAllocated(), edgeCount);
    ASSERT_TRUE(reader.edgeIsDeleted(orbit._edgeID));

    EdgeBranching branching;
    EXPECT_FALSE(view.branchingCache().lookup(PathExplorationDir::FORWARD, orbitTypes, nodeCount, edgeCount, branching));
}
