#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <memory>
#include <optional>
#include <string_view>

#include "Graph.h"
#include "JobSystem.h"
#include "metadata/GraphMetadata.h"
#include "metadata/LabelSet.h"
#include "metadata/LabelSetHandle.h"
#include "reader/GraphReader.h"
#include "versioning/Change.h"
#include "versioning/CommitBuilder.h"
#include "versioning/CommitWriteBuffer.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"
#include "writers/MetadataBuilder.h"

#include "SimpleGraph.h"
#include "TuringTest.h"

using namespace db;
using namespace turing::test;

class CommitDistinctValuesTest : public TuringTest {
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

    void writeRank(Change& change, NodeID nodeID, int64_t rank) {
        CommitBuilder* tip = change.access().getTip();
        CommitWriteBuffer::UntypedProperty property {
            .propertyID = tip->metadata().getOrCreatePropertyType("rank", ValueType::Int64)._id,
            .value = std::optional<int64_t> {rank},
        };

        tip->writeBuffer().addNodeUpdate(nodeID, property);
    }

    size_t countDistinctRanks(const GraphReader& reader) {
        const std::optional<PropertyType> rank = reader.getMetadata().propTypes().get("rank");
        if (!rank) {
            ADD_FAILURE() << "The graph lacks the property rank";
            return 0;
        }

        const LabelSet noLabels;

        return reader.getDistinctNodePropertyValues(LabelSetHandle(noLabels), rank->_id);
    }

    size_t countMainDistinctRanks() {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();

        return countDistinctRanks(reader);
    }

    std::unique_ptr<JobSystem> _jobSystem;
    std::unique_ptr<Graph> _graph;

    static constexpr NodeID REMY {0};
    static constexpr NodeID ADAM {1};
    static constexpr NodeID MAXIME {8};
};

TEST_F(CommitDistinctValuesTest, countsTheTipOfAChangeAfterEachCommit) {
    std::unique_ptr<Change> change = _graph->newChange();
    writeRank(*change, REMY, 1);
    writeRank(*change, ADAM, 1);
    ASSERT_TRUE(change->access().commit(*_jobSystem));

    const GraphView firstTip = change->access().viewGraph();
    EXPECT_EQ(countDistinctRanks(firstTip.read()), 1u);

    writeRank(*change, MAXIME, 2);
    ASSERT_TRUE(change->access().commit(*_jobSystem));

    const GraphView secondTip = change->access().viewGraph();
    EXPECT_EQ(countDistinctRanks(secondTip.read()), 2u);
}

TEST_F(CommitDistinctValuesTest, countsAgainAfterARebase) {
    std::unique_ptr<Change> change = _graph->newChange();
    writeRank(*change, REMY, 1);
    writeRank(*change, MAXIME, 2);
    ASSERT_TRUE(change->access().commit(*_jobSystem));

    std::unique_ptr<Change> mainChange = _graph->newChange();
    writeRank(*mainChange, ADAM, 3);
    ASSERT_TRUE(mainChange->access().submit(*_jobSystem));
    ASSERT_EQ(countMainDistinctRanks(), 1u);

    ASSERT_TRUE(change->access().submit(*_jobSystem));

    EXPECT_EQ(countMainDistinctRanks(), 3u);
}

TEST_F(CommitDistinctValuesTest, countsTheMergedPartAfterAMerge) {
    std::unique_ptr<Change> change = _graph->newChange();
    writeRank(*change, REMY, 1);
    writeRank(*change, ADAM, 2);
    writeRank(*change, MAXIME, 3);
    ASSERT_TRUE(change->access().submit(*_jobSystem));
    ASSERT_EQ(countMainDistinctRanks(), 3u);

    ASSERT_TRUE(_graph->mergeDataParts(*_jobSystem));

    EXPECT_EQ(countMainDistinctRanks(), 3u);
}
