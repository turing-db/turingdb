#include <gtest/gtest.h>

#include <fstream>
#include <string>

#include <nlohmann/json.hpp>

#include "metadata/GraphMetadata.h"
#include "statistics/StatisticsLoader.h"
#include "versioning/CommitStatistics.h"

#include "FatalException.h"
#include "TuringException.h"
#include "TuringTest.h"

using namespace db;
using namespace turing::test;

class StatisticsFileMalformedTest : public TuringTest {
protected:
    void initialize() override {
        _path = fs::Path {_outDir} / "statistics.json";

        _schema = {
            {"kind", "schema"},
            {"version", 1},
            {"labels", {"Person", "City"}},
            {"edge_types", {"LIVES_IN"}},
            {"property_types", nlohmann::json::array()},
            {"label_sets", {{"Person"}, {"City"}}},
        };
    }

    void expectInvalid(const nlohmann::json& section) {
        nlohmann::json json = {
            {"format", "turingdb-statistics"},
            {"version", 1},
            {"sections", {_schema}},
        };

        if (!section.is_null()) {
            json["sections"].push_back(section);
        }

        {
            std::ofstream file(_path.get());
            file << json.dump(2);
        }

        GraphMetadata metadata;
        CommitStatistics statistics;
        try {
            StatisticsLoader::load(_path, metadata, statistics);
            FAIL() << "The loader accepted " << json.dump();
        } catch (const FatalException& error) {
            FAIL() << "The loader raised an internal error: " << error.what();
        } catch (const TuringException& error) {
            EXPECT_TRUE(std::string(error.what()).starts_with("Invalid statistics file")) << error.what();
        }
    }

    void expectInvalidSchema() {
        expectInvalid(nlohmann::json());
    }

    static nlohmann::json nodeCounts(const nlohmann::json& labels, const nlohmann::json& count) {
        return {
            {"kind", "node_counts"},
            {"version", 1},
            {"entries", {{{"key", {{"labels", labels}}}, {"count", count}}}},
        };
    }

    static nlohmann::json edgeCounts(const nlohmann::json& source, const nlohmann::json& target, const nlohmann::json& count) {
        return {
            {"kind", "edge_counts"},
            {"version", 1},
            {"entries", {{{"key", {{"source_labels", source}, {"edge_type", "LIVES_IN"}, {"target_labels", target}}},
                          {"count", count}}}},
        };
    }

    static nlohmann::json degreeProducts(const nlohmann::json& labels, const nlohmann::json& sum) {
        const nlohmann::json degree = {{"edge_type", "LIVES_IN"}, {"direction", "out"}};

        return {
            {"kind", "degree_products"},
            {"version", 1},
            {"entries", {{{"key", {{"labels", labels}, {"first", degree}, {"second", degree}}}, {"sum", sum}}}},
        };
    }

    fs::Path _path;
    nlohmann::json _schema;
};

TEST_F(StatisticsFileMalformedTest, rejectsADimensionOnAPropertyThatHoldsNoEmbeddings) {
    _schema["property_types"] = {{{"name", "age"}, {"type", "Int64"}, {"dimension", 3}}};
    expectInvalidSchema();
}

TEST_F(StatisticsFileMalformedTest, rejectsAPropertyListedTwiceWithTwoTypes) {
    _schema["property_types"] = {
        {{"name", "vector"}, {"type", "Int64"}},
        {{"name", "vector"}, {"type", "Embedding"}, {"dimension", 3}},
    };
    expectInvalidSchema();
}

TEST_F(StatisticsFileMalformedTest, rejectsAnEmbeddingListedTwiceWithTwoDimensions) {
    _schema["property_types"] = {
        {{"name", "vector"}, {"type", "Embedding"}, {"dimension", 3}},
        {{"name", "vector"}, {"type", "Embedding"}, {"dimension", 4}},
    };
    expectInvalidSchema();
}

TEST_F(StatisticsFileMalformedTest, rejectsANegativeDimension) {
    _schema["property_types"] = {{{"name", "vector"}, {"type", "Embedding"}, {"dimension", -3}}};
    expectInvalidSchema();
}

TEST_F(StatisticsFileMalformedTest, rejectsTheInvalidPropertyType) {
    _schema["property_types"] = {{{"name", "age"}, {"type", "Invalid"}}};
    expectInvalidSchema();
}

TEST_F(StatisticsFileMalformedTest, rejectsAnEmptyLabelSetInTheSchema) {
    _schema["label_sets"].push_back(nlohmann::json::array());
    expectInvalidSchema();
}

TEST_F(StatisticsFileMalformedTest, rejectsAnEmptyLabelSetInTheNodeCounts) {
    expectInvalid(nodeCounts(nlohmann::json::array(), 5));
}

TEST_F(StatisticsFileMalformedTest, rejectsAnEmptyLabelSetInTheEdgeCounts) {
    expectInvalid(edgeCounts(nlohmann::json::array(), {"City"}, 5));
    expectInvalid(edgeCounts({"Person"}, nlohmann::json::array(), 5));
}

TEST_F(StatisticsFileMalformedTest, rejectsAnEmptyLabelSetInTheDegreeProducts) {
    expectInvalid(degreeProducts(nlohmann::json::array(), 5));
}

TEST_F(StatisticsFileMalformedTest, rejectsANegativeCount) {
    expectInvalid(nodeCounts({"Person"}, -1));
    expectInvalid(edgeCounts({"Person"}, {"City"}, -1));
    expectInvalid(degreeProducts({"Person"}, -1));
}

TEST_F(StatisticsFileMalformedTest, rejectsAFractionalCount) {
    expectInvalid(nodeCounts({"Person"}, 2.5));
}
