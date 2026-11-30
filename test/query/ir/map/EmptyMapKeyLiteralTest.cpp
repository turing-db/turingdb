#include <gtest/gtest.h>

#include "WriteQueryTest.h"

using namespace db;
using namespace turing::test;

// {``: 1} is a map with one entry under the key '', as Neo4j answers {``: 1}. A map keeps its
// keys sorted, so '' comes first, and the test rows render it as {: 1}.
class EmptyMapKeyLiteralTest : public WriteQueryTest {
};

TEST_F(EmptyMapKeyLiteralTest, returnsAConstantMapWithAnEmptyKey) {
    expectRows("RETURN {``: 1} AS m", {{"{: 1}"}});
    expectRows("RETURN {b: 2, ``: 1} AS m", {{"{: 1, b: 2}"}});
    expectRows("RETURN {``: 'x', a: null} AS m", {{"{: x, a: null}"}});
}

TEST_F(EmptyMapKeyLiteralTest, returnsANestedConstantMapWithAnEmptyKey) {
    expectRows("RETURN {a: {``: 1}} AS m", {{"{a: {: 1}}"}});
    expectRows("RETURN {``: {``: 1}} AS m", {{"{: {: 1}}"}});
}

TEST_F(EmptyMapKeyLiteralTest, returnsAConstantMapWithAnEmptyKeyInAList) {
    expectRows("RETURN [{``: 1}] AS l", {{"[{: 1}]"}});
    expectRows("RETURN [1, {``: [{``: 2}]}] AS l", {{"[1, {: [{: 2}]}]"}});
}

TEST_F(EmptyMapKeyLiteralTest, readsTheEntryUnderAnEmptyKey) {
    expectRows("RETURN {``: 1}[''] AS v", {{"1"}});
    expectRows("WITH {``: 2, b: 3} AS m RETURN m[''], m.b", {{"2", "3"}});
    expectRows("WITH {``: 2} AS m RETURN m.`` AS v", {{"2"}});
    expectRows("WITH {a: {``: 4}} AS m RETURN m.a[''] AS v", {{"4"}});
    expectRows("UNWIND [{``: 1}, {``: 2}] AS m RETURN m[''] AS v", {{"1"}, {"2"}});
    expectRows("UNWIND ['', 'b'] AS k WITH {``: 1, b: 2} AS m, k RETURN k, m[k] AS v", {{"", "1"}, {"b", "2"}});
}

TEST_F(EmptyMapKeyLiteralTest, countsAnEmptyKeyAmongTheKeys) {
    expectRows("WITH {``: 1, b: 2} AS m RETURN size(keys(m)), '' IN keys(m) AS held", {{"2", "true"}});
}

TEST_F(EmptyMapKeyLiteralTest, comparesMapsWithAnEmptyKey) {
    expectRows("RETURN {``: 1} = {``: 1}, {``: 1} = {a: 1}, {``: 1} = {``: 2}", {{"true", "false", "false"}});
}

TEST_F(EmptyMapKeyLiteralTest, findsAConstantMapWithAnEmptyKeyInAList) {
    expectRows("RETURN {``: 1} IN [{``: 1}] AS found", {{"true"}});
    expectRows("RETURN coalesce(null, {``: 1}) AS m", {{"{: 1}"}});
}

TEST_F(EmptyMapKeyLiteralTest, comparesAConstantAndAComputedMapWithAnEmptyKey) {
    expectRows("WITH 1 AS x RETURN {``: x} = {``: 1} AS same", {{"true"}});
}

TEST_F(EmptyMapKeyLiteralTest, returnsAComputedMapWithAnEmptyKey) {
    expectRows("WITH 1 AS x RETURN {``: x} AS m", {{"{: 1}"}});
    expectRows("MATCH (n:Person {name: 'Remy'}) RETURN {``: n.age} AS m", {{"{: 32}"}});
}

TEST_F(EmptyMapKeyLiteralTest, projectsAnEmptyKeyOfANode) {
    expectRows("MATCH (n:Person {name: 'Remy'}) RETURN n {``: 1} AS m", {{"{: 1}"}});
}

TEST_F(EmptyMapKeyLiteralTest, matchesNoNodeOnAnEmptyPropertyKey) {
    expectRows("MATCH (n:Person {``: 1}) RETURN n.name", {});
    expectRows("MATCH ()-[r {``: 1}]->() RETURN r", {});
}

TEST_F(EmptyMapKeyLiteralTest, storesAMapValueWithAnEmptyKey) {
    applyWrite("MATCH (n:Person {name: 'Remy'}) SET n.attrs = {``: 1, b: 2}");

    expectRows("MATCH (n:Person {name: 'Remy'}) RETURN n.attrs, n.attrs[''] AS v", {{"{: 1, b: 2}", "1"}});
}
