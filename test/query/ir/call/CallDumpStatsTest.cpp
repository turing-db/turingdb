#include <gtest/gtest.h>

#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "ParameterMap.h"
#include "QueryInterpreterV3.h"
#include "QueryStatus.h"

#include "Graph.h"
#include "SimpleGraph.h"
#include "SystemAccessor.h"
#include "SystemManager.h"
#include "metadata/GraphMetadata.h"
#include "metadata/LabelSet.h"
#include "statistics/StatisticsLoader.h"
#include "versioning/ChangeID.h"
#include "versioning/CommitHash.h"
#include "versioning/CommitStatistics.h"
#include "versioning/Tombstones.h"
#include "versioning/Transaction.h"
#include "views/GraphView.h"

#include "FileUtils.h"
#include "StringRowSink.h"
#include "TuringTest.h"
#include "TuringTestEnv.h"

using namespace db;
using namespace turing::test;

class CallDumpStatsTest : public TuringTest {
public:
    void initialize() override {
        _env = TuringTestEnv::create(fs::Path {_outDir} / "turing");

        SystemAccessor system = _env->getSystemManager().accessUnique();
        Graph* graph = system.createGraph(_graphName);
        SimpleGraph::createSimpleGraph(graph);

        _interpreter = std::make_unique<QueryInterpreterV3>(&_env->getSystemManager(), &_env->getMem(), &_env->getCompilerContext());
    }

protected:
    void runQuery(std::string_view query, QueryStatus& status, StringRowSink& sink) {
        const ParameterMap noParameters;
        _interpreter->execute(status,
                              query,
                              _graphName,
                              CommitHash::head(),
                              ChangeID::head(),
                              &sink,
                              &noParameters);
    }

    const std::string _graphName {"simpledb"};
    std::unique_ptr<TuringTestEnv> _env;
    std::unique_ptr<QueryInterpreterV3> _interpreter;
};

TEST_F(CallDumpStatsTest, writesTheStatisticsOfTheCommitIntoTheDataDirectory) {
    QueryStatus status;
    StringRowSink sink;
    runQuery("CALL db.dump_stats('statistics.json') YIELD path RETURN path", status, sink);
    ASSERT_TRUE(status.isOk()) << status.getError();

    const std::vector<StringRowSink::Row> expected {{"statistics.json"}};
    EXPECT_EQ(sink.getRows(), expected);

    const fs::Path path = _env->getConfig().getDataDir() / "statistics.json";
    ASSERT_TRUE(FileUtils::exists(path.get()));

    GraphMetadata metadata;
    CommitStatistics loaded;
    StatisticsLoader::load(path, metadata, loaded);

    const std::optional<LabelID> person = metadata.labels().get("Person");
    ASSERT_TRUE(person.has_value());

    const LabelSet persons = LabelSet::fromList({*person});
    const DataPartSpan noParts;
    const Tombstones noTombstones;
    const size_t loadedPersons = loaded.countNodes(noParts, noTombstones, persons.handle());

    SystemAccessor system = _env->getSystemManager().accessShared();
    Graph* graph = system.getGraph(_graphName);
    ASSERT_NE(graph, nullptr);

    const FrozenCommitTx transaction = graph->openTransaction();
    const GraphView view = transaction.viewGraph();
    CommitStatistics& statistics = view.statistics();
    const LabelSet graphPersons = LabelSet::fromList({*view.metadata().labels().get("Person")});

    EXPECT_GT(loadedPersons, 0u);
    EXPECT_EQ(loadedPersons, statistics.countNodes(view.dataparts(), view.tombstones(), graphPersons.handle()));
}

TEST_F(CallDumpStatsTest, rejectsAPathOutsideTheDataDirectory) {
    QueryStatus status;
    StringRowSink sink;
    runQuery("CALL db.dump_stats('../statistics.json')", status, sink);

    ASSERT_FALSE(status.isOk());
    EXPECT_NE(status.getError().find("must be relative"), std::string::npos) << status.getError();
}
