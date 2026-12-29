#include <gtest/gtest.h>

#include <stddef.h>
#include <stdint.h>

#include <initializer_list>
#include <memory>
#include <optional>
#include <string_view>

#include "Graph.h"
#include "HyperLogLog.h"
#include "JobSystem.h"
#include "datapart/DataPart.h"
#include "mergers/DataPartMerger.h"
#include "metadata/GraphMetadata.h"
#include "metadata/LabelSet.h"
#include "reader/GraphReader.h"
#include "versioning/Change.h"
#include "versioning/CommitBuilder.h"
#include "versioning/CommitWriteBuffer.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"
#include "writers/DataPartBuilder.h"
#include "writers/GraphWriter.h"

#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

// The sketch a part holds for the values of property on the nodes of exactly these labels
const HyperLogLog* findSketch(const DataPart& part,
                              const GraphMetadata& metadata,
                              std::string_view property,
                              std::initializer_list<std::string_view> labels) {
    const std::optional<PropertyType> propertyType = metadata.propTypes().get(property);
    if (!propertyType) {
        ADD_FAILURE() << "The graph lacks the property " << property;
        return nullptr;
    }

    LabelSet labelset;
    for (const std::string_view label : labels) {
        const std::optional<LabelID> labelID = metadata.labels().get(label);
        if (!labelID) {
            ADD_FAILURE() << "The graph lacks the label " << label;
            return nullptr;
        }

        labelset.set(*labelID);
    }

    const std::optional<LabelSetID> labelsetID = metadata.labelsets().get(labelset);
    if (!labelsetID) {
        return nullptr;
    }

    const NodePropertySketches& sketches = part.nodePropertySketches();
    const auto propertyIt = sketches.find(propertyType->_id);
    if (propertyIt == sketches.end()) {
        return nullptr;
    }

    const LabelSetSketches& labelsetSketches = propertyIt->second;
    const auto sketchIt = labelsetSketches.find(*metadata.labelsets().getValue(*labelsetID));
    if (sketchIt == labelsetSketches.end()) {
        return nullptr;
    }

    return &sketchIt->second._distinctValues;
}

size_t countDistinct(const DataPart& part,
                     const GraphMetadata& metadata,
                     std::string_view property,
                     std::initializer_list<std::string_view> labels) {
    const HyperLogLog* sketch = findSketch(part, metadata, property, labels);
    return sketch ? sketch->getDistinct() : 0;
}

}

class NodePropertySketchTest : public TuringTest {
protected:
    void initialize() override {
        _jobSystem = std::make_unique<JobSystem>();
        _jobSystem->init();

        _graph = Graph::create();
    }

    void terminate() override {
        _jobSystem->terminate();
    }

    void addPerson(GraphWriter& writer, std::initializer_list<std::string_view> labels, std::string_view name) {
        const NodeID node = writer.addNode(labels);
        writer.addNodeProperty<types::String>(node, "name", std::string_view {name});
    }

    std::unique_ptr<JobSystem> _jobSystem;
    std::unique_ptr<Graph> _graph;
};

TEST_F(NodePropertySketchTest, sketchesEachLabelSetApart) {
    GraphWriter writer(_graph.get(), _jobSystem.get());
    addPerson(writer, {"Person"}, "Alice");
    addPerson(writer, {"Person"}, "Bob");
    addPerson(writer, {"Person"}, "Carol");
    addPerson(writer, {"Person"}, "Alice");
    addPerson(writer, {"Person", "Employee"}, "Alice");
    addPerson(writer, {"Person", "Employee"}, "Dave");
    addPerson(writer, {"Person", "Employee"}, "Eve");

    const NodeID young = writer.addNode({"Person"});
    const NodeID old = writer.addNode({"Person"});
    writer.addNodeProperty<types::Int64>(young, "age", 30);
    writer.addNodeProperty<types::Int64>(old, "age", 30);
    ASSERT_TRUE(writer.submit());

    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const GraphMetadata& metadata = reader.getMetadata();
    ASSERT_EQ(reader.dataparts().size(), 1);
    const DataPart& part = *reader.dataparts().back();

    EXPECT_EQ(countDistinct(part, metadata, "name", {"Person"}), 3);
    EXPECT_EQ(countDistinct(part, metadata, "name", {"Person", "Employee"}), 3);
    EXPECT_EQ(countDistinct(part, metadata, "age", {"Person"}), 1);
    EXPECT_EQ(findSketch(part, metadata, "age", {"Person", "Employee"}), nullptr);

    HyperLogLog everyPerson = *findSketch(part, metadata, "name", {"Person"});
    everyPerson.merge(*findSketch(part, metadata, "name", {"Person", "Employee"}));
    EXPECT_EQ(everyPerson.getDistinct(), 5);
}

TEST_F(NodePropertySketchTest, sketchesValuesWrittenOnNodesOfEarlierParts) {
    GraphWriter writer(_graph.get(), _jobSystem.get());
    addPerson(writer, {"Person"}, "Alice");
    const NodeID bob = writer.addNode({"Person", "Employee"});
    writer.addNodeProperty<types::String>(bob, "name", "Bob");
    ASSERT_TRUE(writer.commit());

    writer.addNodeProperty<types::String>(bob, "name", "Robert");
    addPerson(writer, {"Person", "Employee"}, "Zoe");
    addPerson(writer, {"Person", "Employee"}, "Zoe");
    ASSERT_TRUE(writer.submit());

    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const GraphMetadata& metadata = reader.getMetadata();
    ASSERT_EQ(reader.dataparts().size(), 2);
    const DataPart& part = *reader.dataparts().back();

    EXPECT_EQ(countDistinct(part, metadata, "name", {"Person", "Employee"}), 2);
    EXPECT_EQ(findSketch(part, metadata, "name", {"Person"}), nullptr);
}

TEST_F(NodePropertySketchTest, leavesOutNulls) {
    GraphWriter writer(_graph.get(), _jobSystem.get());
    const NodeID person = writer.addNode({"Person"});
    writer.addNodeProperty<types::Int64>(person, "age", 30);
    ASSERT_TRUE(writer.submit());

    std::unique_ptr<Change> change = _graph->newChange();
    CommitBuilder* tip = change->access().getTip();
    CommitWriteBuffer::UntypedProperty property {
        .propertyID = tip->metadata().getOrCreatePropertyType("age", ValueType::Int64)._id,
        .value = std::optional<int64_t> {},
    };
    tip->writeBuffer().addNodeUpdate(person, property);
    ASSERT_TRUE(change->access().submit(*_jobSystem));

    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const GraphMetadata& metadata = reader.getMetadata();
    const DataPart& part = *reader.dataparts().back();

    EXPECT_EQ(findSketch(part, metadata, "age", {"Person"}), nullptr);
}

TEST_F(NodePropertySketchTest, mergedPartSketchesTheUnion) {
    GraphWriter writer(_graph.get(), _jobSystem.get());
    addPerson(writer, {"Person"}, "Alice");
    addPerson(writer, {"Person"}, "Bob");
    addPerson(writer, {"Person", "Employee"}, "Carol");
    ASSERT_TRUE(writer.commit());

    addPerson(writer, {"Person"}, "Bob");
    addPerson(writer, {"Person"}, "Dave");
    addPerson(writer, {"Person", "Employee"}, "Carol");
    addPerson(writer, {"Person", "Employee"}, "Eve");
    ASSERT_TRUE(writer.commit());

    CommitBuilder* commitBuilder = writer.openWriteTransaction().commitBuilder();
    ASSERT_EQ(commitBuilder->commitData().allDataparts().size(), 2);

    const DataPartMerger merger(&commitBuilder->commitData(), commitBuilder->metadata());
    std::unique_ptr<DataPartBuilder> dataPartBuilder = merger.merge(commitBuilder->commitData().allDataparts());

    const GraphView view = commitBuilder->viewGraph();
    DataPart merged(0, 0);
    ASSERT_TRUE(merged.load(view, *_jobSystem, *dataPartBuilder));

    const GraphMetadata& metadata = view.metadata();
    EXPECT_EQ(countDistinct(merged, metadata, "name", {"Person"}), 3);
    EXPECT_EQ(countDistinct(merged, metadata, "name", {"Person", "Employee"}), 2);
}

// Two changes made side by side each create a label set, so the one submitted second is
// rebased and its part's sketches take the IDs main gave its labels and property types
TEST_F(NodePropertySketchTest, rebasedPartKeepsItsSketches) {
    GraphWriter robots(_graph.get(), _jobSystem.get());
    const NodeID robot = robots.addNode({"Robot"});
    robots.addNodeProperty<types::Int64>(robot, "serial", 7);
    addPerson(robots, {"Robot", "Android"}, "Data");
    addPerson(robots, {"Robot", "Android"}, "Lore");
    ASSERT_TRUE(robots.commit());

    GraphWriter planets(_graph.get(), _jobSystem.get());
    const NodeID mars = planets.addNode({"Planet"});
    planets.addNodeProperty<types::Double>(mars, "mass", 0.107);
    ASSERT_TRUE(planets.submit());

    ASSERT_TRUE(robots.submit());

    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const GraphMetadata& metadata = reader.getMetadata();
    ASSERT_EQ(reader.dataparts().size(), 3);
    const DataPart& robotPart = *reader.dataparts()[1];

    EXPECT_EQ(countDistinct(robotPart, metadata, "name", {"Robot", "Android"}), 2);
    EXPECT_EQ(countDistinct(robotPart, metadata, "serial", {"Robot"}), 1);
    EXPECT_EQ(findSketch(robotPart, metadata, "mass", {"Planet"}), nullptr);
}
