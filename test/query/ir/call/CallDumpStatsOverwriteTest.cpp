#include <gtest/gtest.h>

#include <signal.h>
#include <sys/resource.h>

#include <algorithm>
#include <filesystem>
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

#include "FileUtils.h"
#include "StringRowSink.h"
#include "TuringTest.h"
#include "TuringTestEnv.h"

using namespace db;
using namespace turing::test;

namespace {

using SignalHandler = void (*)(int);

// RLIMIT_FSIZE makes a write past the limit come back short, then fail with EFBIG,
// as a full disk does.
class FileSizeLimit {
public:
    explicit FileSizeLimit(rlim_t limit)
    {
        getrlimit(RLIMIT_FSIZE, &_previousLimit);
        _previousHandler = signal(SIGXFSZ, SIG_IGN);

        const struct rlimit newLimit {limit, _previousLimit.rlim_max};
        setrlimit(RLIMIT_FSIZE, &newLimit);
    }

    ~FileSizeLimit() {
        setrlimit(RLIMIT_FSIZE, &_previousLimit);
        signal(SIGXFSZ, _previousHandler);
    }

    FileSizeLimit(const FileSizeLimit&) = delete;
    FileSizeLimit& operator=(const FileSizeLimit&) = delete;

private:
    struct rlimit _previousLimit {};
    SignalHandler _previousHandler {nullptr};
};

void listNames(const std::filesystem::path& directory, std::vector<std::string>& names) {
    names.clear();
    for (const auto& entry : std::filesystem::directory_iterator(directory)) {
        names.push_back(entry.path().filename().string());
    }

    std::sort(names.begin(), names.end());
}

}

class CallDumpStatsOverwriteTest : public TuringTest {
public:
    void initialize() override {
        _env = TuringTestEnv::create(fs::Path {_outDir} / "turing");

        SystemManager& systemManager = _env->getSystemManager();
        SystemAccessor system = systemManager.accessUnique();
        Graph* graph = system.createGraph(_graphName);
        SimpleGraph::createSimpleGraph(graph);

        _interpreter = std::make_unique<QueryInterpreterV3>(&systemManager, &_env->getMem(), &_env->getCompilerContext());

        const TuringConfig& config = _env->getConfig();
        const fs::Path dataDir = config.getDataDir();
        _dataDir = dataDir.get();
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
    std::filesystem::path _dataDir;
};

TEST_F(CallDumpStatsOverwriteTest, dumpOverALongerFileWritesACompleteStatisticsFile) {
    const std::filesystem::path target = _dataDir / "statistics.json";
    ASSERT_TRUE(FileUtils::writeFile(target, std::string(1024 * 1024, '\0')));

    std::vector<std::string> namesBefore;
    listNames(_dataDir, namesBefore);

    QueryStatus status;
    StringRowSink sink;
    runQuery("CALL db.dump_stats('statistics.json') YIELD path RETURN path", status, sink);
    ASSERT_TRUE(status.isOk()) << status.getError();

    const std::vector<StringRowSink::Row> expectedRows {{"statistics.json"}};
    EXPECT_EQ(sink.getRows(), expectedRows);

    std::string content;
    ASSERT_TRUE(FileUtils::readContent(target, content));
    EXPECT_EQ(content.find('\0'), std::string::npos);

    GraphMetadata metadata;
    CommitStatistics loaded;
    StatisticsLoader::load(fs::Path {target.string()}, metadata, loaded);

    const LabelMap& labels = metadata.labels();
    const std::optional<LabelID> person = labels.get("Person");
    ASSERT_TRUE(person.has_value());

    const LabelSet persons = LabelSet::fromList({*person});
    const DataPartSpan noParts;
    const Tombstones noTombstones;
    EXPECT_EQ(loaded.countNodes(noParts, noTombstones, persons.handle()), 8u);

    std::vector<std::string> names;
    listNames(_dataDir, names);
    EXPECT_EQ(names, namesBefore);
}

TEST_F(CallDumpStatsOverwriteTest, dumpThatRunsOutOfSpaceLeavesTheExistingFileUnchanged) {
    const std::filesystem::path target = _dataDir / "people.jsonl";
    const std::string original = "{\"important\":\"import source\"}\n";
    ASSERT_TRUE(FileUtils::writeFile(target, original));

    std::vector<std::string> namesBefore;
    listNames(_dataDir, namesBefore);

    QueryStatus status;
    StringRowSink sink;
    {
        const FileSizeLimit limit(64);
        runQuery("CALL db.dump_stats('people.jsonl') YIELD path RETURN path", status, sink);
    }

    ASSERT_FALSE(status.isOk());
    EXPECT_NE(status.getError().find("Cannot write the statistics file"), std::string::npos) << status.getError();

    std::string content;
    ASSERT_TRUE(FileUtils::readContent(target, content));
    EXPECT_EQ(content, original);

    std::vector<std::string> names;
    listNames(_dataDir, names);
    EXPECT_EQ(names, namesBefore);
}

TEST_F(CallDumpStatsOverwriteTest, dumpThatRunsOutOfSpaceLeavesNoStatisticsFile) {
    std::vector<std::string> namesBefore;
    listNames(_dataDir, namesBefore);

    QueryStatus status;
    StringRowSink sink;
    {
        const FileSizeLimit limit(64);
        runQuery("CALL db.dump_stats('statistics.json') YIELD path RETURN path", status, sink);
    }

    ASSERT_FALSE(status.isOk());
    EXPECT_NE(status.getError().find("Cannot write the statistics file"), std::string::npos) << status.getError();

    std::vector<std::string> names;
    listNames(_dataDir, names);
    EXPECT_EQ(names, namesBefore);
}
