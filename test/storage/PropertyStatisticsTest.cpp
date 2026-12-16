#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <memory>
#include <optional>
#include <string_view>

#include "Graph.h"
#include "JobSystem.h"
#include "datapart/DataPart.h"
#include "datapart/EdgeRecord.h"
#include "metadata/GraphMetadata.h"
#include "properties/PropertyManager.h"
#include "reader/GraphReader.h"
#include "versioning/Change.h"
#include "versioning/CommitBuilder.h"
#include "versioning/CommitWriteBuffer.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"
#include "writers/MetadataBuilder.h"

#include "GraphTestUtils.h"
#include "SimpleGraph.h"
#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

bool edgeHoldsValue(const GraphReader& reader, PropertyTypeID ptID, EdgeID edgeID) {
    const EntityID entityID {edgeID.getValue()};
    const DataPartSpan parts = reader.getView().dataparts();

    for (size_t partIndex = parts.size(); partIndex > 0; partIndex--) {
        const PropertyManager& properties = parts[partIndex - 1]->edgeProperties();
        const auto containerIt = properties.find(ptID);
        if (containerIt == properties.end()) {
            continue;
        }

        const PropertyContainer& container = *containerIt->second;
        if (container.hasEntry(entityID)) {
            return container.has(entityID);
        }
    }

    return false;
}

size_t countNodeValuesOneByOne(const GraphReader& reader, PropertyTypeID ptID) {
    size_t count = 0;
    for (const NodeID nodeID : reader.scanNodes()) {
        if (!reader.nodeIsDeleted(nodeID) && reader.nodeHasProperty(ptID, nodeID)) {
            count++;
        }
    }

    return count;
}

size_t countEdgeValuesOneByOne(const GraphReader& reader, PropertyTypeID ptID) {
    size_t count = 0;
    for (const EdgeRecord& edge : reader.scanOutEdges()) {
        if (!reader.edgeIsDeleted(edge._edgeID) && edgeHoldsValue(reader, ptID, edge._edgeID)) {
            count++;
        }
    }

    return count;
}

void expectPropertyCountsMatchTheGraph(const GraphReader& reader) {
    const size_t propertyTypeCount = reader.getMetadata().propTypes().getCount();

    for (size_t id = 0; id < propertyTypeCount; id++) {
        const PropertyTypeID ptID {static_cast<uint16_t>(id)};
        EXPECT_EQ(reader.getNodePropertyCount(ptID), countNodeValuesOneByOne(reader, ptID))
            << "node property " << id;
        EXPECT_EQ(reader.getEdgePropertyCount(ptID), countEdgeValuesOneByOne(reader, ptID))
            << "edge property " << id;
    }
}

}

class PropertyStatisticsTest : public TuringTest {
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

    PropertyTypeID propertyOf(std::string_view name) {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        const std::optional<PropertyType> property = reader.getMetadata().propTypes().get(name);
        if (!property) {
            ADD_FAILURE() << "The graph lacks the property " << name;
            return PropertyTypeID {};
        }

        return property->_id;
    }

    EdgeID edgeBetween(NodeID source, NodeID target) {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();

        return findEdge(reader, source, target);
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

    void deleteEdge(Change& change, EdgeID edgeID) {
        CommitBuilder* tip = change.access().getTip();
        tip->writeBuffer().addDeletedEdge(edgeID);
    }

    void expectMainMatchesTheGraph() {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();

        expectPropertyCountsMatchTheGraph(reader);
    }

    size_t countMainNodeValues(PropertyTypeID ptID) {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();

        return reader.getNodePropertyCount(ptID);
    }

    size_t countMainEdgeValues(PropertyTypeID ptID) {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();

        return reader.getEdgePropertyCount(ptID);
    }

    std::unique_ptr<JobSystem> _jobSystem;
    std::unique_ptr<Graph> _graph;

    static constexpr NodeID REMY {0};
    static constexpr NodeID ADAM {1};
    static constexpr NodeID GHOSTS {6};
    static constexpr NodeID MAXIME {8};
};

TEST_F(PropertyStatisticsTest, countsTheValuesOfSimpleDB) {
    EXPECT_EQ(countMainNodeValues(propertyOf("age")), 2u);
    EXPECT_EQ(countMainNodeValues(propertyOf("dob")), 4u);

    expectMainMatchesTheGraph();
}

TEST_F(PropertyStatisticsTest, countsAnOverwrittenValueOnce) {
    const PropertyTypeID age = propertyOf("age");

    std::unique_ptr<Change> change = _graph->newChange();
    writeNodeValue(*change, REMY, "age", 33);
    writeNodeValue(*change, MAXIME, "age", 29);
    ASSERT_TRUE(change->access().submit(*_jobSystem));

    EXPECT_EQ(countMainNodeValues(age), 3u);
    expectMainMatchesTheGraph();
}

TEST_F(PropertyStatisticsTest, leavesOutARemovedValue) {
    const PropertyTypeID age = propertyOf("age");

    std::unique_ptr<Change> change = _graph->newChange();
    writeNodeValue(*change, ADAM, "age", std::nullopt);
    ASSERT_TRUE(change->access().submit(*_jobSystem));

    EXPECT_EQ(countMainNodeValues(age), 1u);
    expectMainMatchesTheGraph();
}

TEST_F(PropertyStatisticsTest, countsAValueWrittenAfterARemove) {
    const PropertyTypeID age = propertyOf("age");

    std::unique_ptr<Change> change = _graph->newChange();
    writeNodeValue(*change, ADAM, "age", std::nullopt);
    ASSERT_TRUE(change->access().commit(*_jobSystem));

    writeNodeValue(*change, ADAM, "age", 40);
    ASSERT_TRUE(change->access().submit(*_jobSystem));

    EXPECT_EQ(countMainNodeValues(age), 2u);
    expectMainMatchesTheGraph();
}

TEST_F(PropertyStatisticsTest, leavesOutTheValuesOfADeletedNode) {
    const PropertyTypeID age = propertyOf("age");
    const PropertyTypeID dob = propertyOf("dob");

    std::unique_ptr<Change> change = _graph->newChange();
    deleteNode(*change, REMY);
    ASSERT_TRUE(change->access().submit(*_jobSystem));

    EXPECT_EQ(countMainNodeValues(age), 1u);
    EXPECT_EQ(countMainNodeValues(dob), 3u);
    expectMainMatchesTheGraph();
}

TEST_F(PropertyStatisticsTest, leavesOutAValueOverwrittenThenDeletedInOneCommit) {
    const PropertyTypeID age = propertyOf("age");

    std::unique_ptr<Change> change = _graph->newChange();
    writeNodeValue(*change, REMY, "age", 33);
    deleteNode(*change, REMY);
    ASSERT_TRUE(change->access().submit(*_jobSystem));

    EXPECT_EQ(countMainNodeValues(age), 1u);
    expectMainMatchesTheGraph();
}

TEST_F(PropertyStatisticsTest, leavesOutAValueRemovedThenDeletedInOneCommit) {
    const PropertyTypeID age = propertyOf("age");

    std::unique_ptr<Change> change = _graph->newChange();
    writeNodeValue(*change, ADAM, "age", std::nullopt);
    deleteNode(*change, ADAM);
    ASSERT_TRUE(change->access().submit(*_jobSystem));

    EXPECT_EQ(countMainNodeValues(age), 1u);
    expectMainMatchesTheGraph();
}

TEST_F(PropertyStatisticsTest, countsAgainOnceACommitOnlyDeletes) {
    const PropertyTypeID age = propertyOf("age");
    ASSERT_EQ(countMainNodeValues(age), 2u);

    std::unique_ptr<Change> change = _graph->newChange();
    deleteNode(*change, ADAM);
    ASSERT_TRUE(change->access().submit(*_jobSystem));

    EXPECT_EQ(countMainNodeValues(age), 1u);
    expectMainMatchesTheGraph();
}

TEST_F(PropertyStatisticsTest, countsTheEdgeValuesAfterAnOverwriteARemoveAndADelete) {
    const PropertyTypeID duration = propertyOf("duration");
    const EdgeID remyAdam = edgeBetween(REMY, ADAM);
    const EdgeID adamRemy = edgeBetween(ADAM, REMY);
    const EdgeID ghostsRemy = edgeBetween(GHOSTS, REMY);
    ASSERT_TRUE(remyAdam.isValid());
    ASSERT_TRUE(adamRemy.isValid());
    ASSERT_TRUE(ghostsRemy.isValid());

    const size_t durationsBefore = countMainEdgeValues(duration);

    std::unique_ptr<Change> change = _graph->newChange();
    writeEdgeValue(*change, remyAdam, "duration", 25);
    writeEdgeValue(*change, adamRemy, "duration", std::nullopt);
    deleteEdge(*change, ghostsRemy);
    ASSERT_TRUE(change->access().submit(*_jobSystem));

    EXPECT_EQ(countMainEdgeValues(duration), durationsBefore - 2);
    expectMainMatchesTheGraph();
}

TEST_F(PropertyStatisticsTest, countsTheTipOfAChangeBeforeItsSubmit) {
    const PropertyTypeID age = propertyOf("age");

    std::unique_ptr<Change> change = _graph->newChange();
    writeNodeValue(*change, REMY, "age", 33);
    ASSERT_TRUE(change->access().commit(*_jobSystem));

    deleteNode(*change, ADAM);
    ASSERT_TRUE(change->access().commit(*_jobSystem));

    const GraphView tip = change->access().viewGraph();
    const GraphReader reader = tip.read();
    EXPECT_EQ(reader.getNodePropertyCount(age), 1u);
    expectPropertyCountsMatchTheGraph(reader);
}

TEST_F(PropertyStatisticsTest, countsANewChangeBeforeItsFirstCommit) {
    const PropertyTypeID age = propertyOf("age");

    std::unique_ptr<Change> mainChange = _graph->newChange();
    writeNodeValue(*mainChange, REMY, "age", 33);
    deleteNode(*mainChange, ADAM);
    ASSERT_TRUE(mainChange->access().submit(*_jobSystem));

    std::unique_ptr<Change> change = _graph->newChange();
    const GraphView tip = change->access().viewGraph();
    const GraphReader reader = tip.read();
    EXPECT_EQ(reader.getNodePropertyCount(age), 1u);
    expectPropertyCountsMatchTheGraph(reader);
}

TEST_F(PropertyStatisticsTest, countsAgainAfterARebase) {
    const PropertyTypeID age = propertyOf("age");

    std::unique_ptr<Change> change = _graph->newChange();
    writeNodeValue(*change, REMY, "age", 33);
    writeNodeValue(*change, MAXIME, "age", 29);
    ASSERT_TRUE(change->access().commit(*_jobSystem));

    std::unique_ptr<Change> mainChange = _graph->newChange();
    writeNodeValue(*mainChange, REMY, "age", 34);
    deleteNode(*mainChange, ADAM);
    ASSERT_TRUE(mainChange->access().submit(*_jobSystem));
    ASSERT_EQ(countMainNodeValues(age), 1u);

    ASSERT_TRUE(change->access().submit(*_jobSystem));

    EXPECT_EQ(countMainNodeValues(age), 2u);
    expectMainMatchesTheGraph();
}

TEST_F(PropertyStatisticsTest, countsTheMergedContainersAfterAMerge) {
    std::unique_ptr<Change> change = _graph->newChange();
    writeNodeValue(*change, REMY, "age", 33);
    writeNodeValue(*change, ADAM, "age", std::nullopt);
    deleteNode(*change, MAXIME);
    ASSERT_TRUE(change->access().submit(*_jobSystem));

    ASSERT_TRUE(_graph->mergeDataParts(*_jobSystem));

    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const DataPartSpan parts = reader.getView().dataparts();
    ASSERT_EQ(parts.size(), 1u);

    for (const auto& [ptID, container] : parts[0]->nodeProperties()) {
        EXPECT_EQ(reader.getNodePropertyCount(ptID), container->size());
    }

    for (const auto& [ptID, container] : parts[0]->edgeProperties()) {
        EXPECT_EQ(reader.getEdgePropertyCount(ptID), container->size());
    }

    expectPropertyCountsMatchTheGraph(reader);
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
