#include <gtest/gtest.h>

#include <stddef.h>

#include <string>
#include <string_view>

#include "QueryInterpreterV3.h"
#include "QueryStatus.h"

#include "StringRowSink.h"
#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

class ConditionalLimitOverScanTest : public WriteQueryTest {
protected:
    void explainNL(std::string_view query, std::string& program) {
        StringRowSink sink;
        const QueryStatus status = runQuery(std::string("EXPLAIN (nl) ") + std::string(query), &sink);
        ASSERT_TRUE(status.isOk()) << "query: " << query << "\nerror: " << status.getError();
        ASSERT_EQ(sink.getRows().size(), 1);

        program = sink.getRows().front().back();
    }

    // The header of the nl.for over the iterator @param source makes, up to its type
    static std::string_view loopOver(std::string_view program, std::string_view source) {
        const size_t sourceOp = program.find(source);
        if (sourceOp == std::string_view::npos) {
            return {};
        }

        const size_t assignment = program.rfind(" = ", sourceOp);
        const size_t nameStart = program.rfind('%', assignment);
        const std::string iterator = " in " + std::string(program.substr(nameStart, assignment - nameStart)) + " ";

        const size_t loop = program.find(iterator, sourceOp);
        if (loop == std::string_view::npos) {
            return {};
        }

        return program.substr(loop, program.find(':', loop) - loop);
    }

    void expectLimitedLoopOver(std::string_view source, std::string_view query) {
        std::string program;
        explainNL(query, program);

        const std::string_view loop = loopOver(program, source);
        EXPECT_NE(loop.find("limit %"), std::string_view::npos) << "query: " << query << "\nloop: " << loop << "\n" << program;
    }
};

static constexpr std::string_view CALL_OVER_A_SCAN =
    "MATCH (n:Person) "
    "CALL (n) { WHEN n.isFrench THEN { RETURN 1 AS y } ELSE { RETURN 2 AS y } } "
    "RETURN y LIMIT 2";

static constexpr std::string_view OPTIONAL_CALL_OVER_A_SCAN =
    "MATCH (n:Person) "
    "OPTIONAL CALL (n) { WHEN n.isFrench THEN { RETURN 1 AS y } ELSE { RETURN 2 AS y } } "
    "RETURN y LIMIT 2";

static constexpr std::string_view OPTIONAL_CALL_OVER_AN_UNWIND =
    "UNWIND range(1, 300000) AS x "
    "OPTIONAL CALL (x) { WHEN x % 2 = 0 THEN { RETURN x AS y } ELSE { RETURN -x AS y } } "
    "RETURN y LIMIT 2";

static constexpr std::string_view OPTIONAL_CALL_DROPPING_ROWS =
    "UNWIND range(1, 300000) AS x "
    "OPTIONAL CALL (x) { WHEN x % 2 = 0 THEN { RETURN x AS y } } "
    "RETURN y LIMIT 2";

TEST_F(ConditionalLimitOverScanTest, stopsTheScanFeedingTheWhen) {
    expectLimitedLoopOver("nl.scan_nodes_by_label", CALL_OVER_A_SCAN);
    expectLimitedLoopOver("nl.scan_nodes_by_label", OPTIONAL_CALL_OVER_A_SCAN);
}

TEST_F(ConditionalLimitOverScanTest, stopsTheLoopFeedingTheWhenOfAnOptionalCall) {
    expectLimitedLoopOver("nl.unwind_range", OPTIONAL_CALL_OVER_AN_UNWIND);
    expectLimitedLoopOver("nl.unwind_range", OPTIONAL_CALL_DROPPING_ROWS);
}

TEST_F(ConditionalLimitOverScanTest, keepsTheFirstRowsInInputOrder) {
    for (const size_t chunkSize : {1, 7, 65'536}) {
        SCOPED_TRACE(chunkSize);
        _interpreter->setChunkSize(chunkSize);

        expectRowsInOrder(CALL_OVER_A_SCAN, {{"1"}, {"1"}});
        expectRowsInOrder(OPTIONAL_CALL_OVER_A_SCAN, {{"1"}, {"1"}});
        expectRowsInOrder(OPTIONAL_CALL_OVER_AN_UNWIND, {{"-1"}, {"2"}});
        expectRowsInOrder(OPTIONAL_CALL_DROPPING_ROWS, {{"null"}, {"2"}});
    }
}
