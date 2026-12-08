#include <gtest/gtest.h>

#include <stddef.h>

#include <string>

#include "QueryInterpreterV3.h"

#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

class ReadBehindRemoveInBodyTest : public WriteQueryTest {
protected:
    // Runs @param scenario once per chunk size, each over a (:Hub<s> {state: 'old', other: 1})
    template <typename Scenario>
    void atEveryChunkSize(Scenario scenario) {
        for (const size_t chunkSize : {1, 7, 65'536}) {
            SCOPED_TRACE(chunkSize);

            const std::string s = std::to_string(_fixtureCount++);

            _interpreter->setChunkSize(65'536);
            applyWrite("CREATE (:Hub" + s + " {state: 'old', other: 1})");

            _interpreter->setChunkSize(chunkSize);
            scenario(s);
        }

        _interpreter->setChunkSize(65'536);
    }

    size_t _fixtureCount {0};
};

TEST_F(ReadBehindRemoveInBodyTest, readsNoPropertyBehindItsRemoveInABranch) {
    atEveryChunkSize([this](const std::string& s) {
        expectWriteRows("MATCH (h:Hub" + s + ") CALL (h) { WHEN true THEN { REMOVE h.state RETURN h.state AS t LIMIT 1 } } RETURN t",
                        {{"null"}});
    });
}

TEST_F(ReadBehindRemoveInBodyTest, readsNoPropertyBehindItsRemoveInALoopOfTheBody) {
    atEveryChunkSize([this](const std::string& s) {
        expectWriteRows("MATCH (h:Hub" + s + ") CALL (h) { UNWIND [1] AS i REMOVE h.state RETURN h.state AS t LIMIT 1 } RETURN t",
                        {{"null"}});
    });
}

TEST_F(ReadBehindRemoveInBodyTest, readsNoPropertyBehindASetToNull) {
    atEveryChunkSize([this](const std::string& s) {
        expectWriteRows("MATCH (h:Hub" + s + ") CALL (h) { WHEN true THEN { SET h.state = null RETURN h.state AS t LIMIT 1 } } RETURN t",
                        {{"null"}});
    });
}

TEST_F(ReadBehindRemoveInBodyTest, readsWhatASetOfAMapLeft) {
    atEveryChunkSize([this](const std::string& s) {
        expectWriteRows("MATCH (h:Hub" + s + ") "
                        "CALL (h) { WHEN true THEN { SET h += {state: 'merged'} RETURN h.state AS t, h.other AS o LIMIT 1 } } "
                        "RETURN t, o",
                        {{"merged", "1"}});

        expectWriteRows("MATCH (h:Hub" + s + ") "
                        "CALL (h) { WHEN true THEN { SET h = {state: 'replaced'} RETURN h.state AS t, h.other AS o LIMIT 1 } } "
                        "RETURN t, o",
                        {{"replaced", "null"}});
    });
}
