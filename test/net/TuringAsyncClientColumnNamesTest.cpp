#include <gtest/gtest.h>

#include <stddef.h>
#include <string>
#include <string_view>
#include <vector>

#include "ProtoServerTest.h"
#include "ProtoTestUtils.h"
#include "QueryResultFormatter.h"
#include "TuringAsyncClient.h"
#include "dataframe/Dataframe.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr std::string_view FIRST_AGE_NAME = "the_first_age_column_with_a_name_longer_than_any_small_string_buffer";
constexpr std::string_view FIRST_CITY_NAME = "the_first_city_column_with_a_name_longer_than_any_small_string_buffer";
constexpr std::string_view SECOND_NAME = "the_second_column_with_a_name_longer_than_any_small_string_buffer";

void collectChunk(const Dataframe* dataframe,
                  std::vector<std::vector<std::string>>& chunkNames,
                  size_t& rowCount) {
    std::vector<std::string>& names = chunkNames.emplace_back();
    QueryResultFormatter::appendHeader(names, dataframe);

    rowCount += dataframe->getLogicalRowCount();
}

}

class TuringAsyncClientColumnNamesTest : public ProtoServerTest {
};

TEST_F(TuringAsyncClientColumnNamesTest, namesOnlyTheColumnsOfTheCurrentQuery) {
    net::proto::TuringAsyncClient client("127.0.0.1", std::to_string(_port), &_env->getMem());
    client.setGraphName("simpledb");
    client.connect();

    const std::string firstQuery = "UNWIND range(1, " + std::to_string(TWO_CHUNK_ROW_COUNT) + ") AS x "
                                 + "RETURN x AS " + std::string(FIRST_AGE_NAME) + ", "
                                 + "'Paris' + toString(x) AS " + std::string(FIRST_CITY_NAME);

    std::vector<std::vector<std::string>> firstChunkNames;
    size_t firstRowCount = 0;
    ASSERT_NO_FATAL_FAILURE(runAsyncProtoQuery(&client, firstQuery, [&firstChunkNames, &firstRowCount](const Dataframe* dataframe) {
        collectChunk(dataframe, firstChunkNames, firstRowCount);
    }));

    const std::string secondQuery = "UNWIND range(1, 3) AS x RETURN x AS " + std::string(SECOND_NAME);

    std::vector<std::vector<std::string>> secondChunkNames;
    size_t secondRowCount = 0;
    ASSERT_NO_FATAL_FAILURE(runAsyncProtoQuery(&client, secondQuery, [&secondChunkNames, &secondRowCount](const Dataframe* dataframe) {
        collectChunk(dataframe, secondChunkNames, secondRowCount);
    }));

    client.disconnect();

    const std::vector<std::string> expectedFirstNames {std::string(FIRST_AGE_NAME), std::string(FIRST_CITY_NAME)};
    ASSERT_GE(firstChunkNames.size(), 2u);
    for (const std::vector<std::string>& names : firstChunkNames) {
        EXPECT_EQ(names, expectedFirstNames);
    }
    EXPECT_EQ(firstRowCount, TWO_CHUNK_ROW_COUNT);

    const std::vector<std::string> expectedSecondNames {std::string(SECOND_NAME)};
    ASSERT_EQ(secondChunkNames.size(), 1u);
    EXPECT_EQ(secondChunkNames.front(), expectedSecondNames);
    EXPECT_EQ(secondRowCount, 3u);
}
