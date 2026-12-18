#include <gtest/gtest.h>

#include <string>
#include <string_view>

#include "ParameterMap.h"
#include "buffers/ChunkCache.h"

#include "AllocationCounter.h"
#include "JourneyTest.h"

using namespace db;
using namespace turing::test;

// A warm query takes every block of a chunk's size from the chunk cache: none reaches operator
// new while the query compiles and runs. The cache serves the second run from what the first gave
// back, so the second run is the one counted.
class JourneyLargeBlocksTest : public JourneyTest {
protected:
    void initialize() override {
        if (ChunkCache::bypasses()) {
            GTEST_SKIP() << "the chunk cache is bypassed here, as under ASan, so every block uses operator new";
        }

        JourneyTest::initialize();
    }

    void expectNoLargeBlock(std::string_view query, const ParameterMap* parameters) {
        Rows rows;
        run(query, parameters, rows);

        const AllocationCounter counter;
        run(query, parameters, rows);
        EXPECT_EQ(counter.getLargeCount(), 0u) << "query: " << query;
    }
};

TEST_F(JourneyLargeBlocksTest, prunesFourLegs) {
    ParameterMap parameters;
    setParameters(0, 1440, parameters);

    std::string query;
    writePrunedLegs(query, 4);

    expectNoLargeBlock(query, &parameters);
}

TEST_F(JourneyLargeBlocksTest, groupsOnAStringKey) {
    expectNoLargeBlock("UNWIND range(1, 200000) AS i RETURN toString(i % 1000) AS key, count(*) AS rows", nullptr);
}

TEST_F(JourneyLargeBlocksTest, walksToATarget) {
    expectNoLargeBlock("MATCH (stop:MODE), (d:STATION {crs: 'PAD'}) WHERE EXISTS {(stop)-[:NEXT|ARRIVE]->{1,20}(d)} RETURN count(stop)", nullptr);
}

TEST_F(JourneyLargeBlocksTest, collectsIntoGroups) {
    expectNoLargeBlock("UNWIND range(1, 200000) AS i RETURN i % 64 AS group, size(collect(i)) AS values", nullptr);
}

TEST_F(JourneyLargeBlocksTest, sorts) {
    expectNoLargeBlock("UNWIND range(1, 200000) AS i WITH i ORDER BY i % 1000, i DESC WITH collect(i) AS sorted RETURN sorted[0], sorted[-1]", nullptr);
}

TEST_F(JourneyLargeBlocksTest, joinsOnAHashTable) {
    expectNoLargeBlock("UNWIND range(1, 200000) AS x MATCH (s:STATION) WHERE s.minInterchange = x % 12 RETURN count(*)", nullptr);
}
