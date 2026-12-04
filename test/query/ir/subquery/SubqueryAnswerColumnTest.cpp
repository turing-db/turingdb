#include <gtest/gtest.h>

#include <stddef.h>

#include <string_view>

#include "QueryInterpreterV3.h"

#include "iterators/ChunkConfig.h"

#include "IRTestRows.h"
#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// The answers of EXISTS and COUNT subqueries, read where they are used, beside one another, unused
// and inside a call, are the same at every chunk size
class SubqueryAnswerColumnTest : public WriteQueryTest {
protected:
    void expectRowsAtEveryChunkSize(std::string_view query, const Rows& expected) {
        for (const size_t chunkSize : {size_t {1}, size_t {2}, size_t {3}, ChunkConfig::CHUNK_SIZE}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(chunkSize);

            expectRowsInOrder(query, expected);
        }

        _interpreter->setChunkSize(ChunkConfig::CHUNK_SIZE);
    }
};

TEST_F(SubqueryAnswerColumnTest, answersExistsAndCountBesideEachOther) {
    expectRowsAtEveryChunkSize("MATCH (p:Person) WITH p, EXISTS { (p)-[:KNOWS_WELL]->() } AS e, COUNT { (p)-->() } AS c "
                               "RETURN p.name, e, c ORDER BY p.name",
                               {{"Adam", "true", "3"},
                                {"Cyrus", "false", "2"},
                                {"Doruk", "false", "1"},
                                {"Luc", "false", "2"},
                                {"Martina", "false", "1"},
                                {"Maxime", "false", "2"},
                                {"Remy", "true", "4"},
                                {"Suhas", "false", "2"}});
}

TEST_F(SubqueryAnswerColumnTest, answersAnExistsNothingReads) {
    expectRowsAtEveryChunkSize("MATCH (p:Person) WITH p, EXISTS { (p)-->() } AS unused RETURN p.name ORDER BY p.name",
                               {{"Adam"}, {"Cyrus"}, {"Doruk"}, {"Luc"}, {"Martina"}, {"Maxime"}, {"Remy"}, {"Suhas"}});
}

TEST_F(SubqueryAnswerColumnTest, answersACountReadTwice) {
    expectRowsAtEveryChunkSize("MATCH (p:Person) WHERE COUNT { (p)-->() } > 1 "
                               "RETURN p.name, COUNT { (p)-->() } AS c ORDER BY c DESC, p.name",
                               {{"Remy", "4"}, {"Adam", "3"}, {"Cyrus", "2"}, {"Luc", "2"}, {"Maxime", "2"}, {"Suhas", "2"}});
}

TEST_F(SubqueryAnswerColumnTest, answersAnExistsInsideACall) {
    expectRowsAtEveryChunkSize("MATCH (p:Person) CALL (p) { RETURN EXISTS { (p)-[:KNOWS_WELL]->() } AS e, COUNT { (p)-->() } AS c } "
                               "RETURN p.name, e, c ORDER BY p.name",
                               {{"Adam", "true", "3"},
                                {"Cyrus", "false", "2"},
                                {"Doruk", "false", "1"},
                                {"Luc", "false", "2"},
                                {"Martina", "false", "1"},
                                {"Maxime", "false", "2"},
                                {"Remy", "true", "4"},
                                {"Suhas", "false", "2"}});
}
