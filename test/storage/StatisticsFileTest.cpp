#include <gtest/gtest.h>

#include <stddef.h>

#include <fstream>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include <nlohmann/json.hpp>

#include "Graph.h"
#include "JobSystem.h"
#include "datapart/DegreeProducts.h"
#include "datapart/EdgeRecord.h"
#include "metadata/GraphMetadata.h"
#include "metadata/LabelSet.h"
#include "reader/GraphReader.h"
#include "statistics/StatisticsLoader.h"
#include "statistics/StatisticsWriter.h"
#include "versioning/CommitStatistics.h"
#include "versioning/Tombstones.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"
#include "writers/GraphWriter.h"

#include "SimpleGraph.h"
#include "TuringException.h"
#include "TuringTest.h"

using namespace db;
using namespace turing::test;

namespace {

void collectLabelSets(const GraphMetadata& metadata, std::vector<LabelSet>& labelSets) {
    labelSets.emplace_back();
    for (const LabelSetMap::Pair& pair : metadata.labelsets()) {
        labelSets.push_back(*pair._value);
    }

    for (const LabelMap::Pair& pair : metadata.labels()) {
        labelSets.push_back(LabelSet::fromList({pair._id}));
    }
}

void expectSameSchema(const GraphMetadata& expected, const GraphMetadata& loaded) {
    ASSERT_EQ(loaded.labels().getCount(), expected.labels().getCount());
    for (const LabelMap::Pair& pair : expected.labels()) {
        EXPECT_EQ(loaded.labels().getName(pair._id), std::optional<std::string_view> {*pair._name});
    }

    ASSERT_EQ(loaded.edgeTypes().getCount(), expected.edgeTypes().getCount());
    for (const EdgeTypeMap::Pair& pair : expected.edgeTypes()) {
        EXPECT_EQ(loaded.edgeTypes().getName(pair._id), std::optional<std::string_view> {*pair._name});
    }

    ASSERT_EQ(loaded.propTypes().getCount(), expected.propTypes().getCount());
    for (const PropertyTypeMap::Pair& pair : expected.propTypes()) {
        const std::optional<PropertyType> loadedType = loaded.propTypes().get(*pair._name);
        ASSERT_TRUE(loadedType.has_value()) << *pair._name;
        EXPECT_EQ(loadedType->_id, pair._pt._id);
        EXPECT_EQ(loadedType->_valueType, pair._pt._valueType);
        EXPECT_EQ(loaded.propTypes().getEmbeddingDimension(pair._pt._id), pair._embeddingDimension);
    }

    ASSERT_EQ(loaded.labelsets().getCount(), expected.labelsets().getCount());
    for (const LabelSetMap::Pair& pair : expected.labelsets()) {
        EXPECT_EQ(loaded.labelsets().get(*pair._value), std::optional<LabelSetID> {pair._id});
    }
}

void expectSameCounts(const GraphView& view, CommitStatistics& loaded) {
    const DataPartSpan parts = view.dataparts();
    const Tombstones& tombstones = view.tombstones();
    CommitStatistics& statistics = view.statistics();

    const DataPartSpan noParts;
    const Tombstones noTombstones;

    std::vector<LabelSet> labelSets;
    collectLabelSets(view.metadata(), labelSets);

    std::vector<EdgeTypeID> edgeTypes;
    for (const EdgeTypeMap::Pair& pair : view.metadata().edgeTypes()) {
        edgeTypes.push_back(pair._id);
    }

    std::vector<DegreeSelection> selections;
    for (const bool isOut : {true, false}) {
        selections.push_back(DegreeSelection {._isEveryType = true, ._isOut = isOut});
        for (const EdgeTypeID& edgeType : edgeTypes) {
            selections.push_back(DegreeSelection {._edgeTypes = std::span<const EdgeTypeID> {&edgeType, 1},
                                                  ._isOut = isOut});
        }
    }

    for (const LabelSet& labels : labelSets) {
        const LabelSetHandle handle = labels.handle();

        EXPECT_EQ(loaded.countNodes(noParts, noTombstones, handle),
                  statistics.countNodes(parts, tombstones, handle));
        EXPECT_EQ(loaded.countOutEdges(noParts, noTombstones, handle),
                  statistics.countOutEdges(parts, tombstones, handle));
        EXPECT_EQ(loaded.countInEdges(noParts, noTombstones, handle),
                  statistics.countInEdges(parts, tombstones, handle));

        for (const DegreeSelection& first : selections) {
            for (const DegreeSelection& second : selections) {
                EXPECT_EQ(loaded.sumDegreeProducts(noParts, noTombstones, handle, first, second),
                          statistics.sumDegreeProducts(parts, tombstones, handle, first, second));
            }
        }

        for (const LabelSet& targetLabels : labelSets) {
            const LabelSetHandle target = targetLabels.handle();

            EXPECT_EQ(loaded.countEdges(noParts, noTombstones, handle, target),
                      statistics.countEdges(parts, tombstones, handle, target));

            for (const EdgeTypeID edgeType : edgeTypes) {
                EXPECT_EQ(loaded.countEdges(noParts, noTombstones, handle, edgeType, target),
                          statistics.countEdges(parts, tombstones, handle, edgeType, target));
            }
        }
    }
}

void readJson(const fs::Path& path, nlohmann::json& json) {
    std::ifstream file(path.get());
    json = nlohmann::json::parse(file);
}

void writeJson(const fs::Path& path, const nlohmann::json& json) {
    std::ofstream file(path.get());
    file << json.dump(2);
}

}

class StatisticsFileTest : public TuringTest {
protected:
    void initialize() override {
        _jobSystem = std::make_unique<JobSystem>();
        _jobSystem->init();

        _graph = Graph::create();
        SimpleGraph::createSimpleGraph(_graph.get());

        _path = fs::Path {_outDir} / "statistics.json";
    }

    void terminate() override {
        _jobSystem->terminate();
    }

    void expectRoundTrip() {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphView view = transaction.viewGraph();

        StatisticsWriter::write(view, _path);

        GraphMetadata metadata;
        CommitStatistics statistics;
        StatisticsLoader::load(_path, metadata, statistics);

        expectSameSchema(view.metadata(), metadata);
        expectSameCounts(view, statistics);
    }

    std::unique_ptr<JobSystem> _jobSystem;
    std::unique_ptr<Graph> _graph;
    fs::Path _path;

    static constexpr NodeID REMY {0};
    static constexpr NodeID ADAM {1};
    static constexpr NodeID GHOSTS {6};
};

TEST_F(StatisticsFileTest, loadsTheSchemaAndCountsOfSimpleDB) {
    expectRoundTrip();
}

TEST_F(StatisticsFileTest, loadsTheCountsLessTheDeletedNodesAndEdges) {
    GraphWriter writer(_graph.get(), _jobSystem.get());
    const NodeID chess = writer.addNode({"Interest"});
    const NodeID bob = writer.addNode({"Person", "Founder"});
    writer.addEdge("INTERESTED_IN", bob, chess);
    writer.addEdge("KNOWS_WELL", bob, REMY);
    writer.addEdge("KNOWS_WELL", GHOSTS, bob);
    ASSERT_TRUE(writer.submit());

    EdgeID adamRemy;
    {
        const FrozenCommitTx transaction = _graph->openTransaction();
        const GraphReader reader = transaction.readGraph();
        for (const EdgeRecord& edge : reader.scanOutEdges()) {
            if (edge._nodeID == ADAM && edge._otherID == REMY) {
                adamRemy = edge._edgeID;
            }
        }
    }

    ASSERT_TRUE(adamRemy.isValid());

    writer.deleteNode(bob);
    writer.deleteEdge(adamRemy);
    ASSERT_TRUE(writer.submit());

    expectRoundTrip();
}

TEST_F(StatisticsFileTest, skipsTheSectionsItDoesNotKnow) {
    {
        const FrozenCommitTx transaction = _graph->openTransaction();
        StatisticsWriter::write(transaction.viewGraph(), _path);
    }

    nlohmann::json json;
    readJson(_path, json);
    json["sections"].push_back({{"kind", "histograms"},
                                {"version", 1},
                                {"entries", {{{"key", {{"labels", {"Person"}}, {"property", "name"}}},
                                              {"buckets", {1, 2, 3}}}}}});

    for (nlohmann::json& section : json["sections"]) {
        if (section["kind"] == "edge_counts") {
            section["version"] = 2;
        }
    }

    writeJson(_path, json);

    GraphMetadata metadata;
    CommitStatistics statistics;
    StatisticsLoader::load(_path, metadata, statistics);

    const std::optional<LabelID> person = metadata.labels().get("Person");
    ASSERT_TRUE(person.has_value());

    const LabelSet persons = LabelSet::fromList({*person});
    const DataPartSpan noParts;
    const Tombstones noTombstones;
    EXPECT_GT(statistics.countNodes(noParts, noTombstones, persons.handle()), 0u);
    EXPECT_EQ(statistics.countOutEdges(noParts, noTombstones, persons.handle()), 0u);
}

TEST_F(StatisticsFileTest, rejectsAnotherFormatVersion) {
    {
        const FrozenCommitTx transaction = _graph->openTransaction();
        StatisticsWriter::write(transaction.viewGraph(), _path);
    }

    nlohmann::json json;
    readJson(_path, json);
    json["version"] = 2;
    writeJson(_path, json);

    GraphMetadata metadata;
    CommitStatistics statistics;
    EXPECT_THROW(StatisticsLoader::load(_path, metadata, statistics), TuringException);
}

TEST_F(StatisticsFileTest, rejectsALabelTheSchemaDoesNotName) {
    {
        const FrozenCommitTx transaction = _graph->openTransaction();
        StatisticsWriter::write(transaction.viewGraph(), _path);
    }

    nlohmann::json json;
    readJson(_path, json);
    for (nlohmann::json& section : json["sections"]) {
        if (section["kind"] == "node_counts") {
            section["entries"][0]["key"]["labels"] = {"Astronaut"};
        }
    }

    writeJson(_path, json);

    GraphMetadata metadata;
    CommitStatistics statistics;
    EXPECT_THROW(StatisticsLoader::load(_path, metadata, statistics), TuringException);
}

TEST_F(StatisticsFileTest, rejectsAFileThatIsNotJson) {
    {
        std::ofstream file(_path.get());
        file << "not json";
    }

    GraphMetadata metadata;
    CommitStatistics statistics;
    EXPECT_THROW(StatisticsLoader::load(_path, metadata, statistics), TuringException);
}
