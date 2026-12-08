#include <gtest/gtest.h>

#include <stddef.h>

#include <string>

#include "QueryInterpreterV3.h"

#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

class ConditionalUntakenWritingBranchTest : public WriteQueryTest {
protected:
    template <typename Check>
    void atEveryChunkSize(Check check) {
        for (const size_t chunkSize : {1, 7, 65'536}) {
            SCOPED_TRACE(chunkSize);
            _interpreter->setChunkSize(chunkSize);

            check(std::to_string(chunkSize));
        }
    }
};

TEST_F(ConditionalUntakenWritingBranchTest, opensNoFileForABranchNoRowTakes) {
    atEveryChunkSize([this](const std::string& size) {
        applyWrite("MATCH (p:Person) "
                   "CALL (p) { WHEN p.name = 'nobody' THEN { LOAD CSV 'no_such_file.csv' AS row CREATE (:Item" + size + " {name: row[0]}) } }");

        applyWrite("MATCH (p:Person) "
                   "CALL (p) { "
                   "WHEN p.name = 'nobody' THEN { LOAD CSV 'no_such_file.csv' AS row CREATE (:Item" + size + " {name: row[0]}) } "
                   "ELSE { CREATE (:Other" + size + ") } "
                   "}");

        expectRows("MATCH (n:Item" + size + ") RETURN count(n)", {{"0"}});
        expectRows("MATCH (n:Other" + size + ") RETURN count(n)", {{"8"}});
    });
}

TEST_F(ConditionalUntakenWritingBranchTest, opensTheFileOfABranchARowTakes) {
    atEveryChunkSize([this](const std::string& size) {
        expectWriteError("MATCH (p:Person) "
                         "CALL (p) { WHEN p.name = 'Remy' THEN { LOAD CSV 'no_such_file.csv' AS row CREATE (:Item" + size + " {name: row[0]}) } }",
                         "Cannot open CSV file");
    });
}
