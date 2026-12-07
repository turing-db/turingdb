#include <gtest/gtest.h>

#include <stddef.h>

#include <string>
#include <string_view>

#include "QueryInterpreterV3.h"
#include "QueryStatus.h"
#include "versioning/ChangeID.h"

#include "StringRowSink.h"
#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// A body run once per row reads the entity it imports as one value. A read of the graph
// through it that follows a write of the body sees the write, as it does at the top of a query.
class ReadBehindWriteInBodyTest : public WriteQueryTest {
protected:
    template <typename Check>
    void atEveryChunkSize(Check check) {
        for (const size_t chunkSize : {1, 7, 65536}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(chunkSize);

            check(std::to_string(chunkSize));
        }
    }

    // The number of values the nl program of @param query reads once per row of a body
    size_t countRowConstants(std::string_view query) {
        ChangeID changeID;
        openChange(changeID);

        StringRowSink sink;
        const QueryStatus status = runQuery(std::string("EXPLAIN (nl) ") + std::string(query), changeID, &sink);
        EXPECT_TRUE(status.isOk()) << "query: " << query << "\nerror: " << status.getError();
        if (!status.isOk() || sink.getRows().empty()) {
            return 0;
        }

        const std::string_view program = sink.getRows().front().back();
        const std::string_view rowConstant = "nl.row_constant";

        size_t count = 0;
        for (size_t position = program.find(rowConstant); position != std::string_view::npos; position = program.find(rowConstant, position + 1)) {
            count++;
        }

        return count;
    }
};

TEST_F(ReadBehindWriteInBodyTest, readsAPropertyBehindItsSetInABranch) {
    atEveryChunkSize([this](const std::string& size) {
        expectWriteRows("MATCH (h:Person {name: 'Remy'}) "
                        "CALL (h) { WHEN true THEN { SET h.state = 'limited" + size + "' RETURN h.state AS t LIMIT 1 } } "
                        "RETURN t",
                        {{"limited" + size}});

        expectWriteRows("MATCH (h:Person {name: 'Remy'}) "
                        "CALL (h) { WHEN true THEN { SET h.state = 'carried" + size + "' RETURN h.state AS t } } "
                        "RETURN t",
                        {{"carried" + size}});
    });
}

TEST_F(ReadBehindWriteInBodyTest, readsAPropertyTheBodyCreates) {
    atEveryChunkSize([this](const std::string& size) {
        expectWriteRows("MATCH (h:Person {name: 'Adam'}) "
                        "CALL (h) { WHEN true THEN { SET h.fresh" + size + " = 1 RETURN h.fresh" + size + " AS t LIMIT 1 } } "
                        "RETURN t",
                        {{"1"}});
    });
}

// The write is in the loop of the UNWIND, and the read follows it there
TEST_F(ReadBehindWriteInBodyTest, readsAPropertyBehindItsSetInALoopOfTheBody) {
    atEveryChunkSize([this](const std::string& size) {
        expectWriteRows("MATCH (h:Person {name: 'Luc'}) "
                        "CALL (h) { UNWIND [1] AS i SET h.state = 'looped" + size + "' RETURN h.state AS t LIMIT 1 } "
                        "RETURN t",
                        {{"looped" + size}});
    });
}

TEST_F(ReadBehindWriteInBodyTest, readsTheKeysAndThePropertiesBehindASet) {
    atEveryChunkSize([this](const std::string& size) {
        expectWriteRows("MATCH (h:Person {name: 'Suhas'}) "
                        "CALL (h) { "
                        "UNWIND [1] AS i SET h.added" + size + " = 7 "
                        "RETURN 'added" + size + "' IN keys(h) AS known, properties(h).added" + size + " AS value LIMIT 1 "
                        "} "
                        "RETURN known, value",
                        {{"true", "7"}});
    });
}

// What the body reads ahead of its write is the value before it
TEST_F(ReadBehindWriteInBodyTest, readsThePropertyAheadOfItsSetAsItWas) {
    applyWrite("MATCH (h:Person {name: 'Doruk'}) SET h.state = 'before'");

    expectWriteRows("MATCH (h:Person {name: 'Doruk'}) "
                    "CALL (h) { "
                    "UNWIND [1] AS i WITH i, h.state AS was SET h.state = 'after' "
                    "RETURN was, h.state AS now LIMIT 1 "
                    "} "
                    "RETURN was, now",
                    {{"before", "after"}});
}

// A body that writes nothing still reads its row's property once
TEST_F(ReadBehindWriteInBodyTest, readsAPropertyOfABodyThatWritesNothing) {
    atEveryChunkSize([this](const std::string&) {
        expectRows("MATCH (h:Person) WHERE h.name IN ['Remy', 'Adam'] "
                   "CALL (h) { UNWIND [1, 2] AS i RETURN h.name AS n, count(i) AS c } "
                   "RETURN n, c",
                   {{"Remy", "2"}, {"Adam", "2"}});
    });
}

// The write at the top of the query is not one of the body: the body's read of its row is
// still made once per row, as in the query that writes nothing
TEST_F(ReadBehindWriteInBodyTest, readsOnceInABodyBehindAWriteOfTheQueryAround) {
    const size_t readOnly = countRowConstants("MATCH (h:Person {name: 'Remy'}) "
                                              "WITH h "
                                              "CALL (h) { UNWIND [1, 2] AS i RETURN h.name AS n, count(i) AS c } "
                                              "RETURN n, c");

    const size_t behindAWrite = countRowConstants("MATCH (h:Person {name: 'Remy'}) SET h.seen = 1 "
                                                  "WITH h "
                                                  "CALL (h) { UNWIND [1, 2] AS i RETURN h.name AS n, count(i) AS c } "
                                                  "RETURN n, c");

    EXPECT_EQ(readOnly, 2);
    EXPECT_EQ(behindAWrite, readOnly);
}
