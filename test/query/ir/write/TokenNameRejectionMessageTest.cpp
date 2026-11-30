#include <gtest/gtest.h>

#include <string>

#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// An empty key that a map computed per row carries is rejected as the user's input, with the
// same message the analyzer gives a key written in the query, not as an internal error
class TokenNameRejectionMessageTest : public WriteQueryTest {
};

TEST_F(TokenNameRejectionMessageTest, reportsAnEmptyKeyComputedPerRowAsUserInput) {
    ChangeID changeID;
    openChange(changeID);

    const QueryStatus status = runWrite("MATCH (n:Person {name: 'Remy'}) WITH n, {``: n.age} AS m SET n += m", changeID);
    ASSERT_FALSE(status.isOk());

    const std::string error = status.getError();
    EXPECT_NE(error.find("'' is not a valid token name"), std::string::npos) << error;
    EXPECT_EQ(error.find("Unexpected exception"), std::string::npos) << error;
}
