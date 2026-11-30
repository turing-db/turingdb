#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <string_view>

#include "QueryInterpreterV3.h"
#include "QueryStatus.h"

#include "FileUtils.h"
#include "Graph.h"
#include "SimpleGraph.h"
#include "SystemAccessor.h"
#include "SystemManager.h"
#include "versioning/ChangeID.h"
#include "versioning/CommitHash.h"

#include "StringRowSink.h"
#include "TuringTest.h"
#include "TuringTestEnv.h"

using namespace db;
using namespace turing::test;

class ImportOptionEmptyPropertyNameTest : public TuringTest {
public:
    void initialize() override {
        _env = TuringTestEnv::create(fs::Path {_outDir} / "turing");

        SystemAccessor system = _env->getSystemManager().accessUnique();
        Graph* graph = system.createGraph(_sessionGraph);
        SimpleGraph::createSimpleGraph(graph);

        _interpreter = std::make_unique<QueryInterpreterV3>(&_env->getSystemManager(), &_env->getMem(), &_env->getCompilerContext());
    }

protected:
    void writeDataFile(const FileUtils::Path& relativePath, const std::string& content) {
        const FileUtils::Path dataDir {_env->getConfig().getDataDir().get()};
        const FileUtils::Path path = dataDir / relativePath;

        ASSERT_TRUE(FileUtils::writeFile(path, content)) << path;
    }

    void expectError(std::string_view query, std::string_view reason) {
        StringRowSink sink;
        QueryStatus status;
        _interpreter->execute(status,
                              query,
                              _sessionGraph,
                              CommitHash::head(),
                              ChangeID::head(),
                              &sink);
        ASSERT_FALSE(status.isOk()) << "accepted: " << query;

        const std::string error = status.getError();
        EXPECT_NE(error.find(reason), std::string::npos) << query << ": " << error;
    }

    const std::string _sessionGraph = "simpledb";
    std::unique_ptr<TuringTestEnv> _env;
    std::unique_ptr<QueryInterpreterV3> _interpreter;
};

TEST_F(ImportOptionEmptyPropertyNameTest, rejectsAnEmptyPropertyNameInAJsonlImportOption) {
    writeDataFile("options.jsonl", R"({"type":"node","id":"0","labels":["Person"],"properties":{}}
)");

    expectError("LOAD JSONL 'options.jsonl' AS d WITH DATETIMES ['']", "'' is not a valid token name");
    expectError("LOAD JSONL 'options.jsonl' AS u WITH DURATIONS ['']", "'' is not a valid token name");
    expectError("LOAD JSONL 'options.jsonl' AS e WITH EMBEDDINGS [{``, 3}]", "'' is not a valid token name");
}

TEST_F(ImportOptionEmptyPropertyNameTest, rejectsAnEmptyPropertyNameInAParquetImportOption) {
    expectError("LOAD PARQUET 'absent' AS p WITH DURATIONS ['']", "'' is not a valid token name");
}
