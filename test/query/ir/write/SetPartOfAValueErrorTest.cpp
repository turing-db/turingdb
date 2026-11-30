#include <gtest/gtest.h>

#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// A SET whose target is a component of a value, or a key of a map variable, names no
// property, so it is rejected for that and not for its property name
class SetPartOfAValueErrorTest : public WriteQueryTest {
};

TEST_F(SetPartOfAValueErrorTest, rejectsSettingAComponentOfAValue) {
    expectWriteError("WITH duration(3600000000) AS d MATCH (n:Person) SET d.hours = 1", "A duration component cannot name a property.");
    expectWriteError("WITH datetime('2024-01-01T00:00:00Z') AS d MATCH (n:Person) SET d.year = 2020", "A datetime component is computed from a property");
}

TEST_F(SetPartOfAValueErrorTest, rejectsSettingAKeyOfAMapVariable) {
    expectWriteError("WITH {a: 1} AS m MATCH (n:Person) SET m.a = null", "A map key is a value inside a property");
}
