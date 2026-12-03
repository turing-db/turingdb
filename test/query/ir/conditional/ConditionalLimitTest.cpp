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

// A LIMIT behind a WHEN that carries its rows stops the loops feeding the WHEN, and the
// loop draining it where it has one, once its budget is spent
class ConditionalLimitTest : public WriteQueryTest {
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

    void expectLimitedFeedingLoop(std::string_view query) {
        std::string program;
        explainNL(query, program);

        const std::string_view unwindLoop = loopOver(program, "nl.unwind_range");
        EXPECT_NE(unwindLoop.find("limit %"), std::string_view::npos) << "loop: " << unwindLoop << "\n" << program;
    }

    void expectLimitedDrainLoop(std::string_view query) {
        std::string program;
        explainNL(query, program);

        const std::string_view drainLoop = loopOver(program, "nl.row_drain");
        EXPECT_NE(drainLoop.find("limit %"), std::string_view::npos) << "loop: " << drainLoop << "\n" << program;
    }
};

static constexpr std::string_view CALL_FORM =
    "UNWIND range(1, 300000) AS x "
    "CALL (x) { WHEN x % 2 = 0 THEN { RETURN x AS y } ELSE { RETURN -x AS y } } "
    "RETURN y LIMIT 3";

static constexpr std::string_view NEXT_FORM =
    "UNWIND range(1, 300000) AS x RETURN x "
    "NEXT "
    "WHEN x % 2 = 0 THEN { RETURN x AS y } ELSE { RETURN -x AS y } "
    "NEXT "
    "RETURN y LIMIT 3";

static constexpr std::string_view CONSTANT_BRANCHES =
    "UNWIND range(1, 300000) AS x "
    "CALL (x) { WHEN x % 2 = 0 THEN { RETURN 'even' AS y } ELSE { RETURN 'odd' AS y } } "
    "RETURN y LIMIT 3";

// A WHEN with no ELSE drops rows, so it drains them through a loop of its own
static constexpr std::string_view DRAINED_WHEN =
    "UNWIND range(1, 300000) AS x "
    "CALL (x) { WHEN x % 2 = 0 THEN { RETURN x AS y } } "
    "RETURN y LIMIT 3";

TEST_F(ConditionalLimitTest, stopsTheLoopFeedingTheWhen) {
    expectLimitedFeedingLoop(CALL_FORM);
    expectLimitedFeedingLoop(NEXT_FORM);
    expectLimitedFeedingLoop(CONSTANT_BRANCHES);
    expectLimitedFeedingLoop(DRAINED_WHEN);
}

TEST_F(ConditionalLimitTest, stopsTheLoopDrainingTheWhen) {
    expectLimitedDrainLoop(DRAINED_WHEN);
}

TEST_F(ConditionalLimitTest, keepsTheFirstRowsInInputOrder) {
    for (const size_t chunkSize : {1, 7, 65536}) {
        SCOPED_TRACE(chunkSize);
        _interpreter->setChunkSize(chunkSize);

        expectRowsInOrder(CALL_FORM, {{"-1"}, {"2"}, {"-3"}});
        expectRowsInOrder(NEXT_FORM, {{"-1"}, {"2"}, {"-3"}});
        expectRowsInOrder(CONSTANT_BRANCHES, {{"odd"}, {"even"}, {"odd"}});
        expectRowsInOrder(DRAINED_WHEN, {{"2"}, {"4"}, {"6"}});

        expectRowsInOrder("UNWIND range(1, 300000) AS x "
                          "CALL (x) { WHEN x % 2 = 0 THEN { UNWIND [1, 2] AS u RETURN x * 10 + u AS y } ELSE { RETURN -x AS y } } "
                          "RETURN y SKIP 1 LIMIT 4",
                          {{"21"}, {"22"}, {"-3"}, {"41"}});

        expectRowsInOrder("UNWIND range(1, 300000) AS x "
                          "OPTIONAL CALL (x) { WHEN x % 2 = 0 THEN { RETURN x AS y } } "
                          "RETURN count(*) AS c LIMIT 1",
                          {{"300000"}});
    }
}
