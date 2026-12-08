#include <gtest/gtest.h>

#include <stddef.h>

#include <string>
#include <string_view>

#include "QueryInterpreterV3.h"

#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// The queries of TUR-372, each from one (:Enemy {health: 13}) and two hits of 10: every one
// leaves -7, since a row of a write reads what the rows before it wrote
class SetOverRowsOfOneNodeTest : public WriteQueryTest {
protected:
    void expectHealthAfter(std::string_view query, std::string_view health) {
        for (const size_t chunkSize : {1, 7, 65'536}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(65'536);

            const std::string label = "Enemy" + std::to_string(_enemyCount++);
            applyWrite("CREATE (:" + label + " {health: 13}), (:Bullet" + label + " {damage: 10}), (:Bullet" + label + " {damage: 10})");

            std::string text {query};
            for (size_t position = text.find("Enemy"); position != std::string::npos; position = text.find("Enemy", position + label.size())) {
                text.replace(position, 5, label);
            }

            _interpreter->setChunkSize(chunkSize);
            applyWrite(text);
            expectRows("MATCH (e:" + label + ") RETURN e.health", {{std::string(health)}});
        }

        _interpreter->setChunkSize(65'536);
    }

    size_t _enemyCount {0};
};

TEST_F(SetOverRowsOfOneNodeTest, rowsOfOneClauseApplyInTurn) {
    expectHealthAfter("MATCH (e:Enemy) UNWIND [10, 10] AS hit SET e.health = e.health - hit", "-7");
    expectHealthAfter("MATCH (e:Enemy), (b:BulletEnemy) SET e.health = e.health - b.damage", "-7");
}

TEST_F(SetOverRowsOfOneNodeTest, theElementsOfAForeachApplyInTurn) {
    expectHealthAfter("MATCH (e:Enemy) FOREACH (hit IN [10, 10] | SET e.health = e.health - hit)", "-7");
}

TEST_F(SetOverRowsOfOneNodeTest, theItemsOfOneSetApplyOneAfterTheOther) {
    expectHealthAfter("MATCH (e:Enemy) SET e.health = e.health - 10, e.health = e.health - 10", "-7");
}

TEST_F(SetOverRowsOfOneNodeTest, aLaterClauseReadsWhatAnEarlierOneWrote) {
    expectHealthAfter("MATCH (e:Enemy) SET e.health = e.health - 10 SET e.health = e.health - 10", "-7");
    expectHealthAfter("MATCH (e:Enemy) UNWIND [10, 10] AS hit WITH e, sum(hit) AS damage SET e.health = e.health - damage", "-7");
}

TEST_F(SetOverRowsOfOneNodeTest, aBodyRunsOncePerRow) {
    expectHealthAfter("UNWIND [10, 10] AS hit CALL { MATCH (e:Enemy) SET e.health = e.health - 10 }", "-7");
    expectHealthAfter("MATCH (e:Enemy) UNWIND [10, 10] AS hit CALL (e, hit) { SET e.health = e.health - hit }", "-7");
    expectHealthAfter("MATCH (e:Enemy) UNWIND [10, 10] AS hit CALL (e) { WITH e, count(*) AS one SET e.health = e.health - 10 }", "-7");
}
