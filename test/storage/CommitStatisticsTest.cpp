#include <gtest/gtest.h>

#include <stddef.h>

#include <memory>
#include <optional>
#include <string_view>
#include <vector>

#include "Graph.h"
#include "JobSystem.h"
#include "datapart/EdgeRecord.h"
#include "metadata/GraphMetadata.h"
#include "metadata/LabelSet.h"
#include "metadata/LabelSetHandle.h"
#include "reader/GraphReader.h"
#include "versioning/CommitStatistics.h"
#include "versioning/Tombstones.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"
#include "writers/GraphWriter.h"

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

void collectLabelSets(const GraphMetadata& metadata, std::vector<LabelSet>& labelSets) {
    labelSets.emplace_back();
    for (const LabelSetMap::Pair& pair : metadata.labelsets()) {
        labelSets.push_back(*pair._value);
    }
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
        for (const EdgeRecord& edge : reader.scanOutEdges()) {
            if (edge._nodeID == ADAM && edge._otherID == REMY) {
                adamRemy = edge._edgeID;
            }
        }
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
