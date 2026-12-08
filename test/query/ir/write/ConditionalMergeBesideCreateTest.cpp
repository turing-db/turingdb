#include <gtest/gtest.h>

#include <stddef.h>

#include <string>
#include <string_view>

#include "QueryInterpreterV3.h"

#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

class ConditionalMergeBesideCreateTest : public WriteQueryTest {
protected:
    // Runs @param query, whose %T% is a label of this chunk size alone, then counts its nodes
    void expectTagCountAfter(std::string_view query, std::string_view count) {
        for (const size_t chunkSize : {1, 7, 65'536}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(chunkSize);

            const std::string label = "Tag" + std::to_string(_labelCount++);

            std::string text {query};
            for (size_t position = text.find("%T%"); position != std::string::npos; position = text.find("%T%", position)) {
                text.replace(position, 3, label);
            }

            applyWrite(text);
            expectRows("MATCH (t:" + label + ") RETURN count(t)", {{std::string(count)}});
        }

        _interpreter->setChunkSize(65'536);
    }

    size_t _labelCount {0};
};

TEST_F(ConditionalMergeBesideCreateTest, aMergeFindsWhatAnotherBranchCreatedForAnEarlierRow) {
    expectTagCountAfter("UNWIND ['a', 'b', 'c'] AS name "
                        "CALL (name) { WHEN name <> 'a' THEN { MERGE (t:%T% {k: 1}) } ELSE { CREATE (t:%T% {k: 1}) } }",
                        "1");

    expectTagCountAfter("UNWIND ['a', 'b', 'c'] AS name RETURN name "
                        "NEXT WHEN name <> 'a' THEN { MERGE (t:%T% {k: 1}) RETURN 1 AS x } ELSE { CREATE (t:%T% {k: 1}) RETURN 2 AS x }",
                        "1");
}

TEST_F(ConditionalMergeBesideCreateTest, aCreateFollowsWhatAnotherBranchMergedForTheRowsBeforeIt) {
    expectTagCountAfter("UNWIND ['a', 'b', 'c'] AS name "
                        "CALL (name) { WHEN name = 'c' THEN { CREATE (t:%T% {k: 1}) } ELSE { MERGE (t:%T% {k: 1}) } }",
                        "2");

    expectTagCountAfter("UNWIND ['a', 'b', 'c'] AS name RETURN name "
                        "NEXT WHEN name = 'c' THEN { CREATE (t:%T% {k: 1}) RETURN 1 AS x } ELSE { MERGE (t:%T% {k: 1}) RETURN 2 AS x }",
                        "2");
}
