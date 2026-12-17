#include <gtest/gtest.h>

#include <stddef.h>

#include <algorithm>
#include <string>
#include <string_view>
#include <vector>

#include "CallV3Test.h"
#include "StringRowSink.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr std::string_view THROUGH_A_SORT = "MATCH p = (a:Person)-[*1..3]->(b) "
                                            "WITH p, [n IN nodes(p) | n.name] AS names ORDER BY names "
                                            "RETURN names, p";

constexpr std::string_view THROUGH_A_ROW_BUFFER = "MATCH (a:Person) "
                                                  "CALL { WITH a MATCH p = (a)-[*1..2]->(b) RETURN p "
                                                  "UNION ALL WITH a MATCH p = (b)-[*1..2]->(a) RETURN p } "
                                                  "RETURN [n IN nodes(p) | n.name] AS names, p";

}

// A path a variable-length pattern matched is a handle into the walk that found it, valid for the
// step that matched it. A sort and a row buffer take the path built from it, which owns its IDs:
// at two rows a step, their rows are those of one step holding every row.
class PathRefBufferTest : public CallV3Test {
protected:
    void runAt(size_t chunkSize, std::string_view query, std::vector<StringRowSink::Row>& rows) {
        setChunkSize(chunkSize);

        StringRowSink sink;
        runQuery(query, sink);
        rows = sink.getRows();
        std::sort(rows.begin(), rows.end());
    }

    void expectTheRowsOfOneStep(std::string_view query) {
        std::vector<StringRowSink::Row> oneStep;
        std::vector<StringRowSink::Row> twoRowSteps;
        runAt(65536, query, oneStep);
        runAt(2, query, twoRowSteps);

        EXPECT_FALSE(oneStep.empty()) << query;
        EXPECT_EQ(twoRowSteps, oneStep) << query;
    }

    // Whether the line of the nl plan of @param query holding @param op takes a path and no handle
    bool keepsAPathItOwns(std::string_view query, std::string_view op) {
        std::string explained = "EXPLAIN (nl) ";
        explained += query;

        StringRowSink sink;
        runQuery(explained, sink);
        const std::vector<StringRowSink::Row>& rows = sink.getRows();
        if (rows.empty()) {
            return false;
        }

        const std::string& plan = rows.front().back();
        size_t lineStart = 0;
        while (lineStart < plan.size()) {
            const size_t lineEnd = std::min(plan.find('\n', lineStart), plan.size());
            const std::string_view line = std::string_view(plan).substr(lineStart, lineEnd - lineStart);

            const bool holdsTheOp = line.find(op) != std::string_view::npos;
            if (holdsTheOp) {
                const bool holdsAPath = line.find("!storage.path>") != std::string_view::npos;
                const bool holdsAPathHandle = line.find("!storage.path_ref") != std::string_view::npos;
                return holdsAPath && !holdsAPathHandle;
            }

            lineStart = lineEnd + 1;
        }

        return false;
    }
};

TEST_F(PathRefBufferTest, keepsTheMatchedPathThroughASort) {
    EXPECT_TRUE(keepsAPathItOwns(THROUGH_A_SORT, "nl.sort_collect"));
    expectTheRowsOfOneStep(THROUGH_A_SORT);
}

TEST_F(PathRefBufferTest, keepsTheMatchedPathThroughARowBuffer) {
    EXPECT_TRUE(keepsAPathItOwns(THROUGH_A_ROW_BUFFER, "nl.row_collect"));
    expectTheRowsOfOneStep(THROUGH_A_ROW_BUFFER);
}
