#include <gtest/gtest.h>

#include <stddef.h>

#include <string_view>

#include "QueryInterpreterV3.h"

#include "iterators/ChunkConfig.h"

#include "IRTestRows.h"
#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// A subquery tags each row of a step with its position. Over a hop, a filter or a call the steps
// grow and shrink, and every chunk size gives the same rows
class SubqueryRowTagTest : public WriteQueryTest {
protected:
    void expectRowsAtEveryChunkSize(std::string_view query, const Rows& expected) {
        for (const size_t chunkSize : {size_t {1}, size_t {2}, size_t {3}, size_t {5}, ChunkConfig::CHUNK_SIZE}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(chunkSize);

            expectRowsInOrder(query, expected);
        }

        _interpreter->setChunkSize(ChunkConfig::CHUNK_SIZE);
    }
};

TEST_F(SubqueryRowTagTest, padsTheRowsAnOptionalMatchMissed) {
    expectRowsAtEveryChunkSize("MATCH (p:Person)-->(x) OPTIONAL MATCH (x)-[:INTERESTED_IN]->(i) "
                               "RETURN p.name, x.name, i.name ORDER BY p.name, x.name, i.name",
                               {{"Adam", "Bio", "null"},
                                {"Adam", "Cooking", "null"},
                                {"Adam", "Remy", "Computers"},
                                {"Adam", "Remy", "Eighties"},
                                {"Adam", "Remy", "Ghosts"},
                                {"Cyrus", "Gym", "null"},
                                {"Cyrus", "Travel", "null"},
                                {"Doruk", "Gym", "null"},
                                {"Luc", "Animals", "null"},
                                {"Luc", "Computers", "null"},
                                {"Martina", "Cooking", "null"},
                                {"Maxime", "Bio", "null"},
                                {"Maxime", "Padel", "null"},
                                {"Remy", "Adam", "Bio"},
                                {"Remy", "Adam", "Cooking"},
                                {"Remy", "Computers", "null"},
                                {"Remy", "Eighties", "null"},
                                {"Remy", "Ghosts", "null"},
                                {"Suhas", "Gym", "null"},
                                {"Suhas", "JiuJitsu", "null"}});
}

TEST_F(SubqueryRowTagTest, answersAnExistsForEveryRowOfAHop) {
    expectRowsAtEveryChunkSize("MATCH (p:Person)-->(x) RETURN p.name, x.name, EXISTS { (x)-->() } AS e "
                               "ORDER BY p.name, x.name",
                               {{"Adam", "Bio", "false"},
                                {"Adam", "Cooking", "false"},
                                {"Adam", "Remy", "true"},
                                {"Cyrus", "Gym", "false"},
                                {"Cyrus", "Travel", "false"},
                                {"Doruk", "Gym", "false"},
                                {"Luc", "Animals", "false"},
                                {"Luc", "Computers", "false"},
                                {"Martina", "Cooking", "false"},
                                {"Maxime", "Bio", "false"},
                                {"Maxime", "Padel", "false"},
                                {"Remy", "Adam", "true"},
                                {"Remy", "Computers", "false"},
                                {"Remy", "Eighties", "false"},
                                {"Remy", "Ghosts", "true"},
                                {"Suhas", "Gym", "false"},
                                {"Suhas", "JiuJitsu", "false"}});
}

TEST_F(SubqueryRowTagTest, answersACountForEveryRowOfAHop) {
    expectRowsAtEveryChunkSize("MATCH (p:Person)-->(x) RETURN p.name, x.name, COUNT { (x)-->() } AS c "
                               "ORDER BY p.name, x.name",
                               {{"Adam", "Bio", "0"},
                                {"Adam", "Cooking", "0"},
                                {"Adam", "Remy", "4"},
                                {"Cyrus", "Gym", "0"},
                                {"Cyrus", "Travel", "0"},
                                {"Doruk", "Gym", "0"},
                                {"Luc", "Animals", "0"},
                                {"Luc", "Computers", "0"},
                                {"Martina", "Cooking", "0"},
                                {"Maxime", "Bio", "0"},
                                {"Maxime", "Padel", "0"},
                                {"Remy", "Adam", "3"},
                                {"Remy", "Computers", "0"},
                                {"Remy", "Eighties", "0"},
                                {"Remy", "Ghosts", "1"},
                                {"Suhas", "Gym", "0"},
                                {"Suhas", "JiuJitsu", "0"}});
}

TEST_F(SubqueryRowTagTest, collectsForEveryRowOfAHop) {
    expectRowsAtEveryChunkSize("MATCH (p:Person)-->(x) RETURN p.name, x.name, size(COLLECT { MATCH (x)-->(y) RETURN y.name }) AS s "
                               "ORDER BY p.name, x.name",
                               {{"Adam", "Bio", "0"},
                                {"Adam", "Cooking", "0"},
                                {"Adam", "Remy", "4"},
                                {"Cyrus", "Gym", "0"},
                                {"Cyrus", "Travel", "0"},
                                {"Doruk", "Gym", "0"},
                                {"Luc", "Animals", "0"},
                                {"Luc", "Computers", "0"},
                                {"Martina", "Cooking", "0"},
                                {"Maxime", "Bio", "0"},
                                {"Maxime", "Padel", "0"},
                                {"Remy", "Adam", "3"},
                                {"Remy", "Computers", "0"},
                                {"Remy", "Eighties", "0"},
                                {"Remy", "Ghosts", "1"},
                                {"Suhas", "Gym", "0"},
                                {"Suhas", "JiuJitsu", "0"}});
}

TEST_F(SubqueryRowTagTest, answersACountAfterAFilter) {
    expectRowsAtEveryChunkSize("MATCH (p:Person)-->(x) WHERE x.name < 'D' OR x.name > 'P' RETURN p.name, x.name, COUNT { (x)-->() } AS c "
                               "ORDER BY p.name, x.name",
                               {{"Adam", "Bio", "0"},
                                {"Adam", "Cooking", "0"},
                                {"Adam", "Remy", "4"},
                                {"Cyrus", "Travel", "0"},
                                {"Luc", "Animals", "0"},
                                {"Luc", "Computers", "0"},
                                {"Martina", "Cooking", "0"},
                                {"Maxime", "Bio", "0"},
                                {"Maxime", "Padel", "0"},
                                {"Remy", "Adam", "3"},
                                {"Remy", "Computers", "0"}});
}

TEST_F(SubqueryRowTagTest, answersAnExistsInsideACallPerRow) {
    expectRowsAtEveryChunkSize("MATCH (p:Person) CALL (p) { MATCH (p)-->(x) RETURN x, EXISTS { (x)-->() } AS e } "
                               "RETURN p.name, x.name, e ORDER BY p.name, x.name",
                               {{"Adam", "Bio", "false"},
                                {"Adam", "Cooking", "false"},
                                {"Adam", "Remy", "true"},
                                {"Cyrus", "Gym", "false"},
                                {"Cyrus", "Travel", "false"},
                                {"Doruk", "Gym", "false"},
                                {"Luc", "Animals", "false"},
                                {"Luc", "Computers", "false"},
                                {"Martina", "Cooking", "false"},
                                {"Maxime", "Bio", "false"},
                                {"Maxime", "Padel", "false"},
                                {"Remy", "Adam", "true"},
                                {"Remy", "Computers", "false"},
                                {"Remy", "Eighties", "false"},
                                {"Remy", "Ghosts", "true"},
                                {"Suhas", "Gym", "false"},
                                {"Suhas", "JiuJitsu", "false"}});
}
