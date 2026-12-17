#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <initializer_list>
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
#include "versioning/Transaction.h"
#include "writers/GraphWriter.h"

#include "TuringTest.h"

using namespace db;
using namespace turing::test;

class DistinctPropertyValuesTest : public TuringTest {
protected:
    void initialize() override {
        _jobSystem = std::make_unique<JobSystem>();
        _jobSystem->init();

        _graph = Graph::create();

        GraphWriter writer(_graph.get(), _jobSystem.get());
        const NodeID alice = addPerson(writer, {"Person"}, "Alice");
        addPerson(writer, {"Person"}, "Bob");
        addPerson(writer, {"Person"}, "Carol");
        const NodeID dave = addPerson(writer, {"Person", "Employee"}, "Dave");
        addPerson(writer, {"Person", "Employee"}, "Eve");
        writer.addNodeProperty<types::Embedding>(alice, "vec", types::Embedding::Primitive {std::vector<float> {1.0f, 0.0f}});
        addEdge(writer, "KNOWS", alice, dave, 2001);
        addEdge(writer, "KNOWS", dave, alice, 2002);
        addEdge(writer, "WORKS_AT", dave, dave, 2002);
        ASSERT_TRUE(writer.commit());

        addPerson(writer, {"Person"}, "Alice");
        addPerson(writer, {"Person"}, "Frank");
        addPerson(writer, {"Person", "Employee"}, "Dave");
        addPerson(writer, {"Person", "Employee"}, "Grace");
        addPerson(writer, {"Person", "Employee"}, "Alice");
        addEdge(writer, "KNOWS", alice, alice, 2002);
        addEdge(writer, "KNOWS", dave, dave, 2003);
        addEdge(writer, "WORKS_AT", alice, dave, 2004);
        addEdge(writer, "WORKS_AT", dave, alice, 2002);
        ASSERT_TRUE(writer.submit());
    }

    void terminate() override {
        _jobSystem->terminate();
    }

    NodeID addPerson(GraphWriter& writer, std::initializer_list<std::string_view> labels, std::string_view name) {
        const NodeID node = writer.addNode(labels);
        writer.addNodeProperty<types::String>(node, "name", std::string_view {name});

        return node;
    }

    void addEdge(GraphWriter& writer, std::string_view edgeType, NodeID source, NodeID target, int64_t since) {
        const EdgeRecord edge = writer.addEdge(edgeType, source, target);
        writer.addEdgeProperty<types::Int64>(edge, "since", int64_t {since});
    }

    size_t countNodeValues(std::string_view property, std::initializer_list<std::string_view> labels) {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        const GraphMetadata& metadata = reader.getMetadata();

        LabelSet labelset;
        for (const std::string_view label : labels) {
            const std::optional<LabelID> labelID = metadata.labels().get(label);
            EXPECT_TRUE(labelID.has_value());
            labelset.set(*labelID);
        }

        const std::optional<PropertyType> propertyType = metadata.propTypes().get(property);
        EXPECT_TRUE(propertyType.has_value());

        return reader.getDistinctNodePropertyValues(LabelSetHandle(labelset), propertyType->_id);
    }

    size_t countEdgeValues(std::string_view property, std::optional<std::string_view> edgeType) {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        const GraphMetadata& metadata = reader.getMetadata();

        const std::optional<PropertyType> propertyType = metadata.propTypes().get(property);
        EXPECT_TRUE(propertyType.has_value());

        if (!edgeType) {
            return reader.getDistinctEdgePropertyValues(propertyType->_id);
        }

        const std::optional<EdgeTypeID> edgeTypeID = metadata.edgeTypes().get(*edgeType);
        EXPECT_TRUE(edgeTypeID.has_value());

        return reader.getDistinctEdgePropertyValues(*edgeTypeID, propertyType->_id);
    }

    std::unique_ptr<JobSystem> _jobSystem;
    std::unique_ptr<Graph> _graph;
};

TEST_F(DistinctPropertyValuesTest, writesTwoParts) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    EXPECT_EQ(reader.dataparts().size(), 2);
}

TEST_F(DistinctPropertyValuesTest, labelCoversEveryLabelSetHoldingIt) {
    EXPECT_EQ(countNodeValues("name", {"Person"}), 7);
    EXPECT_EQ(countNodeValues("name", {"Employee"}), 4);
    EXPECT_EQ(countNodeValues("name", {"Person", "Employee"}), 4);
}

TEST_F(DistinctPropertyValuesTest, noLabelCoversEveryLabelSet) {
    EXPECT_EQ(countNodeValues("name", {}), 7);
}

TEST_F(DistinctPropertyValuesTest, edgeValuesPerTypeAndAcrossTypes) {
    EXPECT_EQ(countEdgeValues("since", "KNOWS"), 3);
    EXPECT_EQ(countEdgeValues("since", "WORKS_AT"), 2);
    EXPECT_EQ(countEdgeValues("since", std::nullopt), 4);
}

TEST_F(DistinctPropertyValuesTest, unsketchedOrAbsentPropertyHasNoValues) {
    EXPECT_EQ(countNodeValues("vec", {"Person"}), 0);
    EXPECT_EQ(countNodeValues("since", {}), 0);
    EXPECT_EQ(countEdgeValues("name", "KNOWS"), 0);
    EXPECT_EQ(countEdgeValues("name", std::nullopt), 0);
}
