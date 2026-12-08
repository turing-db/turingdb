#include <gtest/gtest.h>

#include <stddef.h>

#include <string>

#include "QueryInterpreterV3.h"

#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// A WHEN that ends a NEXT chain and returns nothing runs once per incoming row, as the same
// WHEN in a CALL does, at any chunk size
class ConditionalEndingNextRowsInTurnTest : public WriteQueryTest {
protected:
    template <typename Scenario>
    void atEveryChunkSize(Scenario scenario) {
        for (const size_t chunkSize : {1, 7, 65'536}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(65'536);

            const std::string s = std::to_string(_fixtureCount++);
            applyWrite("CREATE (:Hub" + s + " {state: 'free', n: 0, last: 0}), (:P" + s + " {name: 'a'}), (:P" + s + " {name: 'b'}), (:P" + s + " {name: 'c'})");

            _interpreter->setChunkSize(chunkSize);
            scenario(s);
        }

        _interpreter->setChunkSize(65'536);
    }

    size_t _fixtureCount {0};
};

TEST_F(ConditionalEndingNextRowsInTurnTest, aConditionReadsWhatItsBranchWroteForTheRowsBefore) {
    atEveryChunkSize([this](const std::string& s) {
        applyWrite("MATCH (p:P" + s + "), (h:Hub" + s + ") RETURN p, h NEXT WHEN h.n < 2 THEN { SET h.n = h.n + 1 }");
        expectRows("MATCH (h:Hub" + s + ") RETURN h.n", {{"2"}});
    });
}

TEST_F(ConditionalEndingNextRowsInTurnTest, aRowTakesTheBranchTheRowsBeforeItLeftItTo) {
    atEveryChunkSize([this](const std::string& s) {
        applyWrite("MATCH (p:P" + s + "), (h:Hub" + s + ") RETURN p, h "
                   "NEXT WHEN h.state = 'free' THEN { SET h.state = 'taken' } ELSE { SET h.late = true }");
        expectRows("MATCH (h:Hub" + s + ") RETURN h.state, h.late", {{"taken", "true"}});
    });
}

TEST_F(ConditionalEndingNextRowsInTurnTest, aMergeFindsWhatAnotherBranchCreatedForAnEarlierRow) {
    atEveryChunkSize([this](const std::string& s) {
        applyWrite("MATCH (p:P" + s + ") RETURN p.name AS name "
                   "NEXT WHEN name = 'c' THEN { CREATE (t:Tag" + s + " {k: 1}) } ELSE { MERGE (t:Tag" + s + " {k: 1}) }");
        expectRows("MATCH (t:Tag" + s + ") RETURN count(t)", {{"2"}});
    });
}

TEST_F(ConditionalEndingNextRowsInTurnTest, twoBranchesWriteOnePropertyInRowOrder) {
    atEveryChunkSize([this](const std::string& s) {
        applyWrite("UNWIND [1, 2, 3] AS i MATCH (h:Hub" + s + ") RETURN i, h "
                   "NEXT WHEN i <> 2 THEN { SET h.last = i } ELSE { SET h.last = -i }");
        expectRows("MATCH (h:Hub" + s + ") RETURN h.last", {{"3"}});
    });
}
