#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <memory>
#include <optional>
#include <string_view>

#include "Graph.h"
#include "JobSystem.h"
#include "metadata/GraphMetadata.h"
#include "reader/GraphReader.h"
#include "versioning/Change.h"
#include "versioning/CommitBuilder.h"
#include "versioning/CommitWriteBuffer.h"
#include "versioning/Transaction.h"
#include "writers/MetadataBuilder.h"

#include "SimpleGraph.h"
#include "TuringTest.h"

using namespace db;
using namespace turing::test;

class RebasedWriteOnDeletedNodeTest : public TuringTest {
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

    void deleteNodeOnMain(NodeID nodeID) {
        std::unique_ptr<Change> change = _graph->newChange();
        CommitBuilder* tip = change->access().getTip();
        CommitWriteBuffer& writeBuffer = tip->writeBuffer();
        writeBuffer.addDeletedNode(nodeID);
        writeBuffer.addHangingEdges(tip->viewGraph());

        ASSERT_TRUE(change->access().submit(*_jobSystem));
    }

    size_t countMainNodeValues(std::string_view name) {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        const std::optional<PropertyType> property = reader.getMetadata().propTypes().get(name);
        if (!property) {
            ADD_FAILURE() << "The graph lacks the property " << name;
            return 0;
        }

        return reader.getNodePropertyCount(property->_id);
    }

    std::unique_ptr<JobSystem> _jobSystem;
    std::unique_ptr<Graph> _graph;

    static constexpr NodeID REMY {0};
    static constexpr NodeID ADAM {1};
};

TEST_F(RebasedWriteOnDeletedNodeTest, removeOfAValueMainDeletedLeavesTheCountOfTheOthers) {
    std::unique_ptr<Change> change = _graph->newChange();
    writeNodeValue(*change, ADAM, "age", std::nullopt);
    ASSERT_TRUE(change->access().commit(*_jobSystem));

    ASSERT_NO_FATAL_FAILURE(deleteNodeOnMain(ADAM));
    ASSERT_EQ(countMainNodeValues("age"), 1u);

    ASSERT_TRUE(change->access().submit(*_jobSystem));

    EXPECT_EQ(countMainNodeValues("age"), 1u);
}

TEST_F(RebasedWriteOnDeletedNodeTest, overwriteOfAValueMainDeletedLeavesTheCountOfTheOthers) {
    std::unique_ptr<Change> change = _graph->newChange();
    writeNodeValue(*change, ADAM, "age", 40);
    ASSERT_TRUE(change->access().commit(*_jobSystem));

    ASSERT_NO_FATAL_FAILURE(deleteNodeOnMain(ADAM));

    ASSERT_TRUE(change->access().submit(*_jobSystem));

    EXPECT_EQ(countMainNodeValues("age"), 1u);
}

TEST_F(RebasedWriteOnDeletedNodeTest, newValueOnANodeMainDeletedIsNotCounted) {
    std::unique_ptr<Change> change = _graph->newChange();
    writeNodeValue(*change, ADAM, "height", 180);
    writeNodeValue(*change, REMY, "height", 175);
    ASSERT_TRUE(change->access().commit(*_jobSystem));

    ASSERT_NO_FATAL_FAILURE(deleteNodeOnMain(ADAM));

    ASSERT_TRUE(change->access().submit(*_jobSystem));

    EXPECT_EQ(countMainNodeValues("height"), 1u);
}

int main(int argc, char** argv) {
    return turing::test::turingTestMain(argc, argv);
}
