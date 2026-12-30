#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <initializer_list>
#include <memory>
#include <optional>
#include <string_view>

#include "Graph.h"
#include "JobSystem.h"
#include "datapart/EdgeRecord.h"
#include "metadata/GraphMetadata.h"
#include "metadata/LabelSet.h"
#include "metadata/LabelSetHandle.h"
#include "reader/GraphReader.h"
#include "statistics/DistinctValueHash.h"
#include "versioning/Transaction.h"
#include "writers/GraphWriter.h"

#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

uint64_t hashCity(std::string_view city) {
    return hashDistinctValue<types::String>(city);
}

uint64_t hashYear(int64_t year) {
    return hashDistinctValue<types::Int64>(year);
}

}

class PropertyValueEstimateTest : public TuringTest {
protected:
    void initialize() override {
        _jobSystem = std::make_unique<JobSystem>();
        _jobSystem->init();

        _graph = Graph::create();

        GraphWriter writer(_graph.get(), _jobSystem.get());
        const NodeID alice = addPerson(writer, {"Person"}, "Glasgow");
        addPerson(writer, {"Person"}, "Glasgow");
        addPerson(writer, {"Person"}, "Glasgow");
        addPerson(writer, {"Person"}, "Paris");
        addPerson(writer, {"Person"}, "Paris");
        addPerson(writer, {"Person"}, "Rome");
        const NodeID dave = addPerson(writer, {"Person", "Employee"}, "Glasgow");
        addPerson(writer, {"Person", "Employee"}, "Glasgow");
        addEdge(writer, "KNOWS", alice, dave, 2001);
        addEdge(writer, "KNOWS", dave, alice, 2001);
        addEdge(writer, "KNOWS", alice, alice, 2002);
        addEdge(writer, "WORKS_AT", dave, dave, 2001);
        ASSERT_TRUE(writer.commit());

        addPerson(writer, {"Person"}, "Glasgow");
        addPerson(writer, {"Person"}, "Paris");
        addPerson(writer, {"Person"}, "Paris");
        addPerson(writer, {"Person"}, "Oslo");
        ASSERT_TRUE(writer.submit());
    }

    void terminate() override {
        _jobSystem->terminate();
    }

    NodeID addPerson(GraphWriter& writer, std::initializer_list<std::string_view> labels, std::string_view city) {
        const NodeID node = writer.addNode(labels);
        writer.addNodeProperty<types::String>(node, "city", std::string_view {city});

        return node;
    }

    void addEdge(GraphWriter& writer, std::string_view edgeType, NodeID source, NodeID target, int64_t since) {
        const EdgeRecord edge = writer.addEdge(edgeType, source, target);
        writer.addEdgeProperty<types::Int64>(edge, "since", int64_t {since});
    }

    LabelSet labelSetOf(const GraphMetadata& metadata, std::initializer_list<std::string_view> labels) {
        LabelSet labelset;
        for (const std::string_view label : labels) {
            const std::optional<LabelID> labelID = metadata.labels().get(label);
            EXPECT_TRUE(labelID.has_value()) << "The graph lacks the label " << label;
            if (labelID) {
                labelset.set(*labelID);
            }
        }

        return labelset;
    }

    PropertyTypeID propertyOf(const GraphMetadata& metadata, std::string_view name) {
        const std::optional<PropertyType> property = metadata.propTypes().get(name);
        EXPECT_TRUE(property.has_value()) << "The graph lacks the property " << name;

        return property ? property->_id : PropertyTypeID {};
    }

    EdgeTypeID edgeTypeOf(const GraphMetadata& metadata, std::string_view name) {
        const std::optional<EdgeTypeID> edgeType = metadata.edgeTypes().get(name);
        EXPECT_TRUE(edgeType.has_value()) << "The graph lacks the edge type " << name;

        return edgeType ? *edgeType : EdgeTypeID {};
    }

    std::unique_ptr<JobSystem> _jobSystem;
    std::unique_ptr<Graph> _graph;
};

TEST_F(PropertyValueEstimateTest, countsACommonNodeValueFromItsList) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const GraphMetadata& metadata = reader.getMetadata();
    const LabelSet personLabels = labelSetOf(metadata, {"Person"});
    const LabelSetHandle persons(personLabels);
    const PropertyTypeID city = propertyOf(metadata, "city");

    EXPECT_EQ(reader.estimateNodesWithPropertyValue(persons, city, hashCity("Glasgow")), 5u);
    EXPECT_EQ(reader.estimateNodesWithPropertyValue(persons, city, hashCity("Paris")), 4u);
}

TEST_F(PropertyValueEstimateTest, spreadsTheRestOfTheNodeValuesOverTheRestOfTheDistinctValues) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const GraphMetadata& metadata = reader.getMetadata();
    const LabelSet personLabels = labelSetOf(metadata, {"Person"});
    const LabelSetHandle persons(personLabels);
    const PropertyTypeID city = propertyOf(metadata, "city");

    EXPECT_EQ(reader.estimateNodesWithPropertyValue(persons, city, hashCity("Rome")), 2u);
    EXPECT_EQ(reader.estimateNodesWithPropertyValue(persons, city, hashCity("Oslo")), 2u);
    EXPECT_EQ(reader.estimateNodesWithPropertyValue(persons, city, hashCity("Tokyo")), 2u);
}

TEST_F(PropertyValueEstimateTest, findsNoNodeForAValueMissingFromAFullList) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const GraphMetadata& metadata = reader.getMetadata();
    const LabelSet employeeLabels = labelSetOf(metadata, {"Employee"});
    const LabelSetHandle employees(employeeLabels);
    const PropertyTypeID city = propertyOf(metadata, "city");

    EXPECT_EQ(reader.estimateNodesWithPropertyValue(employees, city, hashCity("Glasgow")), 2u);
    EXPECT_EQ(reader.estimateNodesWithPropertyValue(employees, city, hashCity("Paris")), 0u);
}

TEST_F(PropertyValueEstimateTest, estimatesEdgeValuesPerTypeAndAcrossTypes) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const GraphMetadata& metadata = reader.getMetadata();
    const EdgeTypeID knows = edgeTypeOf(metadata, "KNOWS");
    const PropertyTypeID since = propertyOf(metadata, "since");

    EXPECT_EQ(reader.estimateEdgesWithPropertyValue(knows, since, hashYear(2001)), 2u);
    EXPECT_EQ(reader.estimateEdgesWithPropertyValue(knows, since, hashYear(2002)), 1u);

    EXPECT_EQ(reader.estimateEdgesWithPropertyValue(since, hashYear(2001)), 2u);
    EXPECT_EQ(reader.estimateEdgesWithPropertyValue(since, hashYear(2002)), 2u);
}

TEST_F(PropertyValueEstimateTest, findsNoRowForAnUnknownPropertyOrEdgeType) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const GraphMetadata& metadata = reader.getMetadata();
    const LabelSet personLabels = labelSetOf(metadata, {"Person"});
    const LabelSetHandle persons(personLabels);
    const PropertyTypeID city = propertyOf(metadata, "city");
    const PropertyTypeID since = propertyOf(metadata, "since");

    EXPECT_EQ(reader.estimateNodesWithPropertyValue(persons, since, hashYear(2001)), 0u);
    EXPECT_EQ(reader.estimateEdgesWithPropertyValue(city, hashCity("Glasgow")), 0u);
    EXPECT_EQ(reader.estimateEdgesWithPropertyValue(edgeTypeOf(metadata, "WORKS_AT"), city, hashCity("Glasgow")), 0u);
}

TEST_F(PropertyValueEstimateTest, mergedPartEstimatesEachRareValueExactly) {
    ASSERT_TRUE(_graph->mergeDataParts(*_jobSystem));

    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const GraphMetadata& metadata = reader.getMetadata();
    const LabelSet personLabels = labelSetOf(metadata, {"Person"});
    const LabelSetHandle persons(personLabels);
    const PropertyTypeID city = propertyOf(metadata, "city");
    ASSERT_EQ(reader.dataparts().size(), 1u);

    EXPECT_EQ(reader.estimateNodesWithPropertyValue(persons, city, hashCity("Glasgow")), 6u);
    EXPECT_EQ(reader.estimateNodesWithPropertyValue(persons, city, hashCity("Paris")), 4u);
    EXPECT_EQ(reader.estimateNodesWithPropertyValue(persons, city, hashCity("Rome")), 1u);
}
