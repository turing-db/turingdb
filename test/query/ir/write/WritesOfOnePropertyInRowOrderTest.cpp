#include <gtest/gtest.h>

#include <stddef.h>

#include <string>
#include <string_view>

#include "QueryInterpreterV3.h"

#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// Two writes of one property, made for different rows by two ops, leave the value of the
// write made last in row order, at any chunk size
class WritesOfOnePropertyInRowOrderTest : public WriteQueryTest {
protected:
    void expectAfter(std::string_view query, std::string_view check, const Rows& rows) {
        for (const size_t chunkSize : {1, 7, 65'536}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(65'536);

            const std::string s = std::to_string(_fixtureCount++);
            applyWrite("CREATE (:Hub" + s + " {last: 0}), (:Peer" + s + " {id: 1}), (:Peer" + s + " {id: 2})");

            _interpreter->setChunkSize(chunkSize);
            applyWrite(relabeled(query, s));
            expectRows(relabeled(check, s), rows);
        }

        _interpreter->setChunkSize(65'536);
    }

    static std::string relabeled(std::string_view query, const std::string& s) {
        std::string text {query};
        for (const std::string_view label : {":Hub", ":Peer"}) {
            for (size_t position = text.find(label); position != std::string::npos; position = text.find(label, position + 1)) {
                text.insert(position + label.size(), s);
            }
        }

        return text;
    }

    size_t _fixtureCount {0};
};

TEST_F(WritesOfOnePropertyInRowOrderTest, theBranchesOfAWhenInACall) {
    expectAfter("UNWIND [1, 2, 3] AS i MATCH (h:Hub) CALL (i, h) { WHEN i <> 2 THEN { SET h.last = i } ELSE { SET h.last = -i } }",
                "MATCH (h:Hub) RETURN h.last",
                {{"3"}});
}

TEST_F(WritesOfOnePropertyInRowOrderTest, aSetAndARemoveInTwoBranches) {
    expectAfter("UNWIND [1, 2, 3] AS i MATCH (h:Hub) CALL (i, h) { WHEN i <> 2 THEN { SET h.last = i } ELSE { REMOVE h.last } }",
                "MATCH (h:Hub) RETURN h.last",
                {{"3"}});
}

TEST_F(WritesOfOnePropertyInRowOrderTest, twoSetsOfACallBodyWithAFilterBetweenThem) {
    expectAfter("UNWIND [1, 2, 3] AS i MATCH (h:Hub) CALL (i, h) { SET h.last = i WITH i, h WHERE i = 2 SET h.last = -i }",
                "MATCH (h:Hub) RETURN h.last",
                {{"3"}});
}

TEST_F(WritesOfOnePropertyInRowOrderTest, aLaterClauseWritesAfterEveryRowOfTheClauseBeforeIt) {
    expectAfter("UNWIND [1, 2, 3] AS i MATCH (h:Hub) SET h.last = i WITH i, h WHERE i = 2 SET h.last = -i",
                "MATCH (h:Hub) RETURN h.last",
                {{"-2"}});
}

TEST_F(WritesOfOnePropertyInRowOrderTest, twoItemsOfOneSetOverNodesTheRowsSwap) {
    expectAfter("UNWIND [[1, 2], [2, 1]] AS pair MATCH (n:Peer {id: pair[0]}), (m:Peer {id: pair[1]}) "
                "SET n.mark = 'n' + toString(pair[0]), m.mark = 'm' + toString(pair[0])",
                "MATCH (p:Peer) RETURN p.id, p.mark ORDER BY p.id",
                {{"1", "m2"}, {"2", "n2"}});
}
