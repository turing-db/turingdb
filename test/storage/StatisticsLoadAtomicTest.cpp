#include <gtest/gtest.h>

#include <fstream>
#include <optional>
#include <string>
#include <vector>

#include <nlohmann/json.hpp>

#include "metadata/GraphMetadata.h"
#include "metadata/LabelSet.h"
#include "statistics/StatisticsLoader.h"
#include "versioning/CommitStatistics.h"
#include "versioning/Tombstones.h"

#include "FatalException.h"
#include "TuringException.h"
#include "TuringTest.h"

using namespace db;
using namespace turing::test;

class StatisticsLoadAtomicTest : public TuringTest {
protected:
    void initialize() override {
        _path = fs::Path {_outDir} / "statistics.json";

        _schema = {
            {"kind", "schema"},
            {"version", 1},
            {"labels", {"Person", "City"}},
            {"edge_types", {"LIVES_IN"}},
            {"property_types", {{{"name", "age"}, {"type", "Int64"}},
                                {{"name", "vector"}, {"type", "Embedding"}, {"dimension", 3}}}},
            {"label_sets", {{"Person"}, {"City"}}},
        };
    }

    void writeFile(const std::vector<nlohmann::json>& sections) {
        const nlohmann::json json = {
            {"format", "turingdb-statistics"},
            {"version", 1},
            {"sections", sections},
        };

        std::ofstream file(_path.get());
        file << json.dump(2);
    }

    void expectRejectedWithNoChange(const std::vector<nlohmann::json>& sections) {
        writeFile(sections);

        const std::string file = nlohmann::json(sections).dump();

        GraphMetadata metadata;
        CommitStatistics statistics;
        try {
            StatisticsLoader::load(_path, metadata, statistics);
            FAIL() << "The loader accepted " << file;
        } catch (const FatalException& error) {
            FAIL() << "The loader raised an internal error: " << error.what();
        } catch (const TuringException& error) {
            EXPECT_TRUE(std::string(error.what()).starts_with("Invalid statistics file")) << error.what();
        }

        EXPECT_EQ(metadata.labels().getCount(), 0u) << file;
        EXPECT_EQ(metadata.edgeTypes().getCount(), 0u) << file;
        EXPECT_EQ(metadata.propTypes().getCount(), 0u) << file;
        EXPECT_EQ(metadata.labelsets().getCount(), 0u) << file;
    }

    static nlohmann::json nodeCounts(const std::vector<nlohmann::json>& entries) {
        return {{"kind", "node_counts"}, {"version", 1}, {"entries", entries}};
    }

    static nlohmann::json nodeCount(const nlohmann::json& labels, const nlohmann::json& count) {
        return {{"key", {{"labels", labels}}}, {"count", count}};
    }

    static nlohmann::json edgeCounts(const nlohmann::json& edgeType, const nlohmann::json& count) {
        return {
            {"kind", "edge_counts"},
            {"version", 1},
            {"entries", {{{"key", {{"source_labels", {"Person"}}, {"edge_type", edgeType}, {"target_labels", {"City"}}}},
                          {"count", count}}}},
        };
    }

    static nlohmann::json degreeProducts(const nlohmann::json& direction) {
        const nlohmann::json first = {{"edge_type", "LIVES_IN"}, {"direction", "out"}};
        const nlohmann::json second = {{"edge_type", "LIVES_IN"}, {"direction", direction}};

        return {
            {"kind", "degree_products"},
            {"version", 1},
            {"entries", {{{"key", {{"labels", {"Person"}}, {"first", first}, {"second", second}}}, {"sum", 6}}}},
        };
    }

    fs::Path _path;
    nlohmann::json _schema;
};

TEST_F(StatisticsLoadAtomicTest, leavesTheMetadataEmptyOnAnUnknownLabelInTheNodeCounts) {
    expectRejectedWithNoChange({_schema, nodeCounts({nodeCount({"Astronaut"}, 3)})});
}

TEST_F(StatisticsLoadAtomicTest, leavesTheMetadataEmptyWhenTheNodeCountsFailAfterANewLabelSet) {
    expectRejectedWithNoChange({_schema, nodeCounts({nodeCount({"Person", "City"}, 1), nodeCount({"Astronaut"}, 3)})});
}

TEST_F(StatisticsLoadAtomicTest, leavesTheMetadataEmptyOnAnUnknownEdgeTypeInTheEdgeCounts) {
    expectRejectedWithNoChange({_schema, edgeCounts("FLIES_TO", 4)});
}

TEST_F(StatisticsLoadAtomicTest, leavesTheMetadataEmptyOnAnUnknownDegreeDirection) {
    expectRejectedWithNoChange({_schema, degreeProducts("sideways")});
}

TEST_F(StatisticsLoadAtomicTest, leavesTheMetadataEmptyOnACountThatIsNotUnsigned) {
    expectRejectedWithNoChange({_schema, nodeCounts({nodeCount({"Person"}, -1)})});
    expectRejectedWithNoChange({_schema, nodeCounts({nodeCount({"Person"}, 2.5)})});
    expectRejectedWithNoChange({_schema, edgeCounts("LIVES_IN", "four")});
}

TEST_F(StatisticsLoadAtomicTest, leavesTheMetadataEmptyOnAMissingKeyInACountEntry) {
    expectRejectedWithNoChange({_schema, nodeCounts({{{"key", {{"labels", {"Person"}}}}}})});
    expectRejectedWithNoChange({_schema, nodeCounts({{{"count", 3}}})});
}

TEST_F(StatisticsLoadAtomicTest, leavesTheMetadataEmptyWhenTheSchemaFailsHalfWay) {
    _schema["property_types"].push_back({{"name", "age"}, {"type", "String"}});
    expectRejectedWithNoChange({_schema});
}

TEST_F(StatisticsLoadAtomicTest, leavesTheMetadataEmptyOnAnUnknownLabelInTheSchemaLabelSets) {
    _schema["label_sets"].push_back({"Astronaut"});
    expectRejectedWithNoChange({_schema});
}

TEST_F(StatisticsLoadAtomicTest, leavesTheMetadataEmptyOnAnEmbeddingListedWithTwoDimensions) {
    _schema["property_types"].push_back({{"name", "vector"}, {"type", "Embedding"}, {"dimension", 4}});
    expectRejectedWithNoChange({_schema});
}

TEST_F(StatisticsLoadAtomicTest, leavesTheMetadataEmptyOnAnUnknownPropertyType) {
    _schema["property_types"].push_back({{"name", "salary"}, {"type", "Int128"}});
    expectRejectedWithNoChange({_schema});
}

TEST_F(StatisticsLoadAtomicTest, leavesTheMetadataEmptyOnACountOfNoLabel) {
    expectRejectedWithNoChange({_schema, nodeCounts({nodeCount(nlohmann::json::array(), 1)})});
}

TEST_F(StatisticsLoadAtomicTest, loadsAnotherFileIntoTheMetadataOfAFailedLoad) {
    writeFile({_schema, nodeCounts({nodeCount({"Astronaut"}, 3)})});

    GraphMetadata metadata;
    CommitStatistics statistics;
    EXPECT_THROW(StatisticsLoader::load(_path, metadata, statistics), TuringException);

    _schema["labels"] = {"City", "Person"};
    _schema["edge_types"] = {"VISITED"};
    _schema["property_types"] = nlohmann::json::array();
    _schema["label_sets"] = {{"City"}, {"Person"}};
    writeFile({_schema, nodeCounts({nodeCount({"City"}, 2), nodeCount({"Person"}, 3)})});

    StatisticsLoader::load(_path, metadata, statistics);

    EXPECT_EQ(metadata.labels().getCount(), 2u);
    EXPECT_EQ(metadata.labels().get("City"), std::optional<LabelID> {0});
    EXPECT_EQ(metadata.labels().get("Person"), std::optional<LabelID> {1});
    EXPECT_EQ(metadata.edgeTypes().getCount(), 1u);
    EXPECT_EQ(metadata.edgeTypes().get("VISITED"), std::optional<EdgeTypeID> {0});
    EXPECT_FALSE(metadata.edgeTypes().get("LIVES_IN").has_value());
    EXPECT_EQ(metadata.propTypes().getCount(), 0u);
    EXPECT_EQ(metadata.labelsets().getCount(), 2u);

    const LabelSet cities = LabelSet::fromList({LabelID {0}});
    const LabelSet persons = LabelSet::fromList({LabelID {1}});
    const DataPartSpan noParts;
    const Tombstones noTombstones;
    EXPECT_EQ(statistics.countNodes(noParts, noTombstones, cities.handle()), 2u);
    EXPECT_EQ(statistics.countNodes(noParts, noTombstones, persons.handle()), 3u);
}

TEST_F(StatisticsLoadAtomicTest, readsTheCountsThroughTheLabelSetsOfTheLoadedMetadata) {
    writeFile({
        _schema,
        nodeCounts({nodeCount({"Person"}, 3), nodeCount({"City"}, 2), nodeCount({"Person", "City"}, 1)}),
        edgeCounts("LIVES_IN", 4),
        degreeProducts("out"),
    });

    GraphMetadata metadata;
    CommitStatistics statistics;
    StatisticsLoader::load(_path, metadata, statistics);

    const std::optional<LabelID> person = metadata.labels().get("Person");
    const std::optional<LabelID> city = metadata.labels().get("City");
    const std::optional<EdgeTypeID> livesIn = metadata.edgeTypes().get("LIVES_IN");
    ASSERT_TRUE(person.has_value());
    ASSERT_TRUE(city.has_value());
    ASSERT_TRUE(livesIn.has_value());
    ASSERT_EQ(metadata.labelsets().getCount(), 3u);

    const PropertyTypeMap& propertyTypes = metadata.propTypes();
    const std::optional<PropertyType> vector = propertyTypes.get("vector");
    ASSERT_TRUE(vector.has_value());
    EXPECT_EQ(propertyTypes.getEmbeddingDimension(vector->_id), std::optional<size_t> {3});

    const DataPartSpan noParts;
    const Tombstones noTombstones;
    for (const LabelSetMap::Pair& pair : metadata.labelsets()) {
        const LabelSet& labelSet = *pair._value;
        const LabelSetHandle handle = labelSet.handle();
        const bool isPerson = labelSet.hasLabel(*person);
        const bool isCity = labelSet.hasLabel(*city);

        if (isPerson && isCity) {
            EXPECT_EQ(statistics.countNodes(noParts, noTombstones, handle), 1u);
        } else if (isPerson) {
            EXPECT_EQ(statistics.countNodes(noParts, noTombstones, handle), 4u);
            EXPECT_EQ(statistics.countOutEdges(noParts, noTombstones, handle), 4u);
        } else {
            EXPECT_EQ(statistics.countNodes(noParts, noTombstones, handle), 3u);
            EXPECT_EQ(statistics.countInEdges(noParts, noTombstones, handle), 4u);
        }
    }

    const LabelSet persons = LabelSet::fromList({*person});
    const LabelSet cities = LabelSet::fromList({*city});
    EXPECT_EQ(statistics.countEdges(noParts, noTombstones, persons.handle(), *livesIn, cities.handle()), 4u);

    const EdgeTypeID livesInType = *livesIn;
    const DegreeSelection livesInOut {._edgeTypes = std::span<const EdgeTypeID> {&livesInType, 1}, ._isOut = true};
    const LabelSetMap& labelSets = metadata.labelsets();
    const std::optional<LabelSetID> personsID = labelSets.get(persons);
    ASSERT_TRUE(personsID.has_value());
    const std::optional<LabelSetHandle> loadedPersons = labelSets.getValue(*personsID);
    ASSERT_TRUE(loadedPersons.has_value());
    EXPECT_EQ(statistics.sumDegreeProducts(noParts, noTombstones, *loadedPersons, livesInOut, livesInOut), 6u);
}
