#include <gtest/gtest.h>

#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// SET n += m names every key of m as a property, the ones over a null too, whether the map
// is written in the query or read from a variable
class SetNullUnderAnEmptyKeyTest : public WriteQueryTest {
};

TEST_F(SetNullUnderAnEmptyKeyTest, rejectsANullUnderAnEmptyKeyOfAMapVariable) {
    expectWriteError("MATCH (n:Person {name: 'Remy'}) WITH n, {``: null} AS m SET n += m", "'' is not a valid token name");
    expectWriteError("MATCH (n:Person {name: 'Remy'}) SET n += {``: null}", "'' is not a valid token name");
}
