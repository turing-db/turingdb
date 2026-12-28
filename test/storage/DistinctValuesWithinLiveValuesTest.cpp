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

#include "GraphTestUtils.h"
#include "SimpleGraph.h"
#include "TuringTest.h"

using namespace db;
using namespace turing::test;

class DistinctValuesWithinLiveValuesTest : public TuringTest {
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

    void writeNodeValue(Change& change, NodeID nodeID, std::string_view name, std::optional<int64_t> value) {
        CommitBuilder* tip = change.access().getTip();
        CommitWriteBuffer::UntypedProperty property {
            .propertyID = tip->metadata().getOrCreatePropertyType(name, ValueType::Int64)._id,
            .value = value,
        };

        tip->writeBuffer().addNodeUpdate(nodeID, property);
    }

    void writeEdgeValue(Change& change, EdgeID edgeID, std::string_view name, std::optional<int64_t> value) {
        CommitBuilder* tip = change.access().getTip();
        CommitWriteBuffer::UntypedProperty property {
            .propertyID = tip->metadata().getOrCreatePropertyType(name, ValueType::Int64)._id,
            .value = value,
        };

        tip->writeBuffer().addEdgeUpdate(edgeID, property);
    }

    void deleteNode(Change& change, NodeID nodeID) {
        CommitBuilder* tip = change.access().getTip();
        CommitWriteBuffer& writeBuffer = tip->writeBuffer();
        writeBuffer.addDeletedNode(nodeID);
        writeBuffer.addHangingEdges(tip->viewGraph());
    }

    EdgeID edgeBetween(NodeID source, NodeID target) {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();

        return findEdge(reader, source, target);
    }

    PropertyTypeID propertyOf(const GraphReader& reader, std::string_view name) {
        const std::optional<PropertyType> property = reader.getMetadata().propTypes().get(name);
        EXPECT_TRUE(property.has_value());

        return property->_id;
    }

    void expectNodeEstimateWithinCount(std::string_view property, std::string_view label) {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        const PropertyTypeID ptID = propertyOf(reader, property);

        const std::optional<LabelID> labelID = reader.getMetadata().labels().get(label);
        ASSERT_TRUE(labelID.has_value());

        LabelSet labelset;
        labelset.set(*labelID);

        const size_t liveValues = reader.getNodePropertyCount(ptID);
        EXPECT_LE(reader.getDistinctNodePropertyValues(LabelSetHandle(labelset), ptID), liveValues);
    }

    void expectEdgeEstimatesWithinCount(std::string_view property, std::string_view edgeType) {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        const PropertyTypeID ptID = propertyOf(reader, property);

        const std::optional<EdgeTypeID> edgeTypeID = reader.getMetadata().edgeTypes().get(edgeType);
        ASSERT_TRUE(edgeTypeID.has_value());

        const size_t liveValues = reader.getEdgePropertyCount(ptID);
        EXPECT_LE(reader.getDistinctEdgePropertyValues(*edgeTypeID, ptID), liveValues);
        EXPECT_LE(reader.getDistinctEdgePropertyValues(ptID), liveValues);
    }

    std::unique_ptr<JobSystem> _jobSystem;
    std::unique_ptr<Graph> _graph;

    static constexpr NodeID REMY {0};
    static constexpr NodeID ADAM {1};
};

TEST_F(DistinctValuesWithinLiveValuesTest, overwrittenNodeValuesStayWithinTheLiveValues) {
    std::unique_ptr<Change> change = _graph->newChange();
    writeNodeValue(*change, REMY, "age", 40);
    ASSERT_TRUE(change->access().commit(*_jobSystem));

    writeNodeValue(*change, REMY, "age", 41);
    ASSERT_TRUE(change->access().commit(*_jobSystem));

    writeNodeValue(*change, REMY, "age", 42);
    ASSERT_TRUE(change->access().submit(*_jobSystem));

    expectNodeEstimateWithinCount("age", "Person");
}

TEST_F(DistinctValuesWithinLiveValuesTest, deletedNodesLeaveNoDistinctValues) {
    std::unique_ptr<Change> change = _graph->newChange();
    deleteNode(*change, REMY);
    deleteNode(*change, ADAM);
    ASSERT_TRUE(change->access().submit(*_jobSystem));

    expectNodeEstimateWithinCount("age", "Person");
}

TEST_F(DistinctValuesWithinLiveValuesTest, overwrittenEdgeValuesStayWithinTheLiveValues) {
    const EdgeID remyAdam = edgeBetween(REMY, ADAM);

    std::unique_ptr<Change> change = _graph->newChange();
    writeEdgeValue(*change, remyAdam, "weight", 1);
    ASSERT_TRUE(change->access().commit(*_jobSystem));

    writeEdgeValue(*change, remyAdam, "weight", 2);
    ASSERT_TRUE(change->access().commit(*_jobSystem));

    writeEdgeValue(*change, remyAdam, "weight", 3);
    ASSERT_TRUE(change->access().submit(*_jobSystem));

    expectEdgeEstimatesWithinCount("weight", "KNOWS_WELL");
}
