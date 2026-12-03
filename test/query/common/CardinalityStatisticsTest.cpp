#include <gtest/gtest.h>

#include <stddef.h>

#include <memory>
#include <vector>

#include "Graph.h"
#include "JobSystem.h"
#include "metadata/LabelSet.h"
#include "reader/GraphReader.h"
#include "versioning/CommitStatistics.h"
#include "versioning/Tombstones.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"
#include "writers/GraphWriter.h"

#include "CardinalityEstimation.h"

#include "GraphTestUtils.h"
#include "SimpleGraph.h"
#include "TuringTest.h"

using namespace db;
using namespace turing::test;

class CardinalityStatisticsTest : public TuringTest {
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

    std::unique_ptr<JobSystem> _jobSystem;
    std::unique_ptr<Graph> _graph;

    static constexpr NodeID REMY {0};
    static constexpr NodeID ADAM {1};
    static constexpr NodeID GHOSTS {6};
};

TEST_F(CardinalityStatisticsTest, everyEstimateIsTheCommitStatistics) {
    EdgeID adamRemy;
    {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        adamRemy = findEdge(reader, ADAM, REMY);
    }

    ASSERT_TRUE(adamRemy.isValid());

    GraphWriter writer(_graph.get(), _jobSystem.get());
    writer.deleteEdge(adamRemy);
    writer.deleteNode(GHOSTS);
    ASSERT_TRUE(writer.submit());

    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphView view = transaction.viewGraph();
    const DataPartSpan parts = view.dataparts();
    const Tombstones& tombstones = view.tombstones();
    CommitStatistics& statistics = view.statistics();
    const CardinalityEstimation estimation(view);

    std::vector<LabelSet> labelSets;
    collectLabelSets(view.metadata(), labelSets);

    const LabelSet allNodes;
    EXPECT_EQ(estimation.estimateEdgeCount(),
              statistics.countEdges(parts, tombstones, allNodes.handle(), allNodes.handle()));

    for (const LabelSet& labels : labelSets) {
        const LabelSetHandle handle = labels.handle();

        EXPECT_EQ(estimation.estimateNodeCount(labels), statistics.countNodes(parts, tombstones, handle));
        EXPECT_EQ(estimation.estimateOutEdgeCount(labels), statistics.countOutEdges(parts, tombstones, handle));
        EXPECT_EQ(estimation.estimateInEdgeCount(labels), statistics.countInEdges(parts, tombstones, handle));

        for (const LabelSet& target : labelSets) {
            EXPECT_EQ(estimation.estimateEdgeCount(labels, target),
                      statistics.countEdges(parts, tombstones, handle, target.handle()));
        }
    }
}
