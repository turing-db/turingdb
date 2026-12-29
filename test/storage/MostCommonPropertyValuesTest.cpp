#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <initializer_list>
#include <memory>
#include <optional>
#include <string_view>

#include "Graph.h"
#include "JobSystem.h"
#include "datapart/DataPart.h"
#include "datapart/EdgeRecord.h"
#include "metadata/GraphMetadata.h"
#include "metadata/LabelSet.h"
#include "metadata/LabelSetHandle.h"
#include "reader/GraphReader.h"
#include "statistics/DistinctValueHash.h"
#include "statistics/MostCommonValues.h"
#include "statistics/PropertySketches.h"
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

class MostCommonPropertyValuesTest : public TuringTest {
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

    const MostCommonValues* findPartCities(const DataPart& part,
                                           const GraphMetadata& metadata,
                                           std::initializer_list<std::string_view> labels) {
        const NodePropertySketches& sketches = part.nodePropertySketches();
        const auto propertyIt = sketches.find(propertyOf(metadata, "city"));
        if (propertyIt == sketches.end()) {
            return nullptr;
        }

        const std::optional<LabelSetID> labelsetID = metadata.labelsets().get(labelSetOf(metadata, labels));
        if (!labelsetID) {
            return nullptr;
        }

        const LabelSetSketches& labelSetSketches = propertyIt->second;
        const auto sketchIt = labelSetSketches.find(*metadata.labelsets().getValue(*labelsetID));
        if (sketchIt == labelSetSketches.end()) {
            return nullptr;
        }

        return &sketchIt->second._mostCommonValues;
    }

    const MostCommonValues* findPartYears(const DataPart& part, const GraphMetadata& metadata, std::string_view edgeType) {
        const EdgePropertySketches& sketches = part.edgePropertySketches();
        const auto propertyIt = sketches.find(propertyOf(metadata, "since"));
        if (propertyIt == sketches.end()) {
            return nullptr;
        }

        const EdgeTypeSketches& edgeTypeSketches = propertyIt->second;
        const auto sketchIt = edgeTypeSketches.find(edgeTypeOf(metadata, edgeType));
        if (sketchIt == edgeTypeSketches.end()) {
            return nullptr;
        }

        return &sketchIt->second._mostCommonValues;
    }

    std::unique_ptr<JobSystem> _jobSystem;
    std::unique_ptr<Graph> _graph;
};

TEST_F(MostCommonPropertyValuesTest, writesTwoParts) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    EXPECT_EQ(reader.dataparts().size(), 2u);
}

TEST_F(MostCommonPropertyValuesTest, partCountsTheNodeValuesOfEachLabelSet) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const GraphMetadata& metadata = reader.getMetadata();
    const DataPart& part = *reader.dataparts().front();

    const MostCommonValues* persons = findPartCities(part, metadata, {"Person"});
    ASSERT_NE(persons, nullptr);
    EXPECT_EQ(persons->getKeptCount(), 2u);
    EXPECT_EQ(persons->getCount(hashCity("Glasgow")), 3u);
    EXPECT_EQ(persons->getCount(hashCity("Paris")), 2u);
    EXPECT_EQ(persons->getCount(hashCity("Rome")), 0u);
    EXPECT_EQ(persons->getTotal(), 6u);
    EXPECT_EQ(persons->getThreshold(), 1u);

    const MostCommonValues* employees = findPartCities(part, metadata, {"Person", "Employee"});
    ASSERT_NE(employees, nullptr);
    EXPECT_EQ(employees->getKeptCount(), 1u);
    EXPECT_EQ(employees->getCount(hashCity("Glasgow")), 2u);
    EXPECT_EQ(employees->getTotal(), 2u);
    EXPECT_EQ(employees->getThreshold(), 0u);
}

TEST_F(MostCommonPropertyValuesTest, partCountsTheEdgeValuesOfEachType) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const GraphMetadata& metadata = reader.getMetadata();
    const DataPart& part = *reader.dataparts().front();

    const MostCommonValues* knows = findPartYears(part, metadata, "KNOWS");
    ASSERT_NE(knows, nullptr);
    EXPECT_EQ(knows->getKeptCount(), 1u);
    EXPECT_EQ(knows->getCount(hashYear(2001)), 2u);
    EXPECT_EQ(knows->getTotal(), 3u);
    EXPECT_EQ(knows->getThreshold(), 1u);

    const MostCommonValues* worksAt = findPartYears(part, metadata, "WORKS_AT");
    ASSERT_NE(worksAt, nullptr);
    EXPECT_EQ(worksAt->getKeptCount(), 0u);
    EXPECT_EQ(worksAt->getTotal(), 1u);
    EXPECT_EQ(worksAt->getThreshold(), 1u);
}

TEST_F(MostCommonPropertyValuesTest, commitMergesTheNodeValuesOfItsParts) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const GraphMetadata& metadata = reader.getMetadata();
    const PropertyTypeID city = propertyOf(metadata, "city");

    MostCommonValues persons;
    reader.getMostCommonNodePropertyValues(LabelSetHandle(labelSetOf(metadata, {"Person"})), city, persons);
    EXPECT_EQ(persons.getKeptCount(), 2u);
    EXPECT_EQ(persons.getCount(hashCity("Glasgow")), 5u);
    EXPECT_EQ(persons.getCount(hashCity("Paris")), 4u);
    EXPECT_EQ(persons.getTotal(), 12u);
    EXPECT_EQ(persons.getThreshold(), 2u);

    MostCommonValues employees;
    reader.getMostCommonNodePropertyValues(LabelSetHandle(labelSetOf(metadata, {"Employee"})), city, employees);
    EXPECT_EQ(employees.getKeptCount(), 1u);
    EXPECT_EQ(employees.getCount(hashCity("Glasgow")), 2u);
    EXPECT_EQ(employees.getTotal(), 2u);
    EXPECT_EQ(employees.getThreshold(), 0u);
}

TEST_F(MostCommonPropertyValuesTest, commitMergesTheEdgeValuesPerTypeAndAcrossTypes) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const GraphMetadata& metadata = reader.getMetadata();
    const PropertyTypeID since = propertyOf(metadata, "since");

    MostCommonValues knows;
    reader.getMostCommonEdgePropertyValues(edgeTypeOf(metadata, "KNOWS"), since, knows);
    EXPECT_EQ(knows.getCount(hashYear(2001)), 2u);
    EXPECT_EQ(knows.getTotal(), 3u);
    EXPECT_EQ(knows.getThreshold(), 1u);

    MostCommonValues everyType;
    reader.getMostCommonEdgePropertyValues(since, everyType);
    EXPECT_EQ(everyType.getCount(hashYear(2001)), 2u);
    EXPECT_EQ(everyType.getTotal(), 4u);
    EXPECT_EQ(everyType.getThreshold(), 2u);
}

TEST_F(MostCommonPropertyValuesTest, mergedPartCountsEveryValueAgain) {
    ASSERT_TRUE(_graph->mergeDataParts(*_jobSystem));

    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const GraphMetadata& metadata = reader.getMetadata();
    ASSERT_EQ(reader.dataparts().size(), 1u);

    MostCommonValues persons;
    reader.getMostCommonNodePropertyValues(LabelSetHandle(labelSetOf(metadata, {"Person"})),
                                           propertyOf(metadata, "city"),
                                           persons);
    EXPECT_EQ(persons.getCount(hashCity("Glasgow")), 6u);
    EXPECT_EQ(persons.getCount(hashCity("Paris")), 4u);
    EXPECT_EQ(persons.getTotal(), 12u);
    EXPECT_EQ(persons.getThreshold(), 1u);
}
