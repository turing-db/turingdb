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

class LoadJsonlEmptyTokenNameTest : public TuringTest {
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

TEST_F(LoadJsonlEmptyTokenNameTest, rejectsAnEmptyPropertyKey) {
    writeDataFile("key.jsonl", R"({"type":"node","id":"0","labels":["Person"],"properties":{"":1}}
)");

    expectError("LOAD JSONL 'key.jsonl' AS key", "'' is not a valid token name");
}

TEST_F(LoadJsonlEmptyTokenNameTest, rejectsAnEmptyLabel) {
    writeDataFile("label.jsonl", R"({"type":"node","id":"0","labels":[""],"properties":{}}
)");

    expectError("LOAD JSONL 'label.jsonl' AS label", "'' is not a valid token name");
}

TEST_F(LoadJsonlEmptyTokenNameTest, rejectsAnEmptyEdgeType) {
    writeDataFile("edgetype.jsonl", R"({"type":"node","id":"0","labels":["Person"],"properties":{}}
{"type":"node","id":"1","labels":["Person"],"properties":{}}
{"type":"relationship","id":"0","label":"","properties":{},"start":0,"end":1}
)");

    expectError("LOAD JSONL 'edgetype.jsonl' AS edgetype", "'' is not a valid token name");
}
