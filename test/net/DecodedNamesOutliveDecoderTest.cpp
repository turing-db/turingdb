#include <gtest/gtest.h>

#include <stddef.h>
#include <string.h>
#include <array>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "LocalMemory.h"
#include "QueryResultFormatter.h"
#include "TuringProtoEncoder.h"
#include "TuringProtoInBuf.h"
#include "TuringProtoOutBuf.h"
#include "TuringResponseDecoder.h"
#include "TuringSink.h"
#include "TuringValueStore.h"
#include "columns/ColumnVector.h"
#include "dataframe/Dataframe.h"
#include "metadata/PropertyType.h"

using namespace db;

namespace {

using Int64 = types::Int64::Primitive;
using StringView = types::String::Primitive;

using turing::test::QueryResultFormatter;

constexpr size_t BUFFER_CAPACITY = 4096;
constexpr size_t HEAP_REUSE_COUNT = 256;

constexpr std::string_view AGE_NAME = "the_age_column_with_a_name_longer_than_any_small_string_buffer";
constexpr std::string_view CITY_NAME = "the_city_column_with_a_name_longer_than_any_small_string_buffer";

struct PersonChunk {
    std::vector<Int64> _ages;
    std::vector<std::string_view> _cities;
};

struct EncodedChunk {
    std::string _chunk;
    std::string _footer;
};

void loadPayload(std::string_view payload, net::proto::TuringProtoInBuf& inBuf) {
    inBuf.reset();
    memcpy(inBuf.data(), payload.data(), payload.size());
    inBuf.increaseWriteOffset(payload.size());
}

void takePayload(net::proto::TuringProtoOutBuf& outBuf, std::string& payload) {
    payload.assign(outBuf.data(), outBuf.size());
    outBuf.reset();
}

void fillTheFreedHeap(std::vector<std::string>& fillers) {
    for (size_t index = 0; index < HEAP_REUSE_COUNT; index++) {
        fillers.emplace_back(AGE_NAME.size(), 'Z');
        fillers.emplace_back(CITY_NAME.size(), 'Z');
    }
}

void encodeResponse(std::span<const PersonChunk> chunks,
                    std::string& header,
                    std::vector<EncodedChunk>& encodedChunks) {
    net::proto::TuringProtoOutBuf outBuf(BUFFER_CAPACITY);
    outBuf.setOnBufferFullCallBack([]() {
        ADD_FAILURE() << "a chunk does not fit one packet";
    });
    net::proto::TuringProtoEncoder encoder(&outBuf);

    const std::array<std::string_view, 2> names {AGE_NAME, CITY_NAME};

    ColumnVector<Int64> ageSchema;
    ColumnVector<StringView> citySchema;
    const std::array<const Column*, 2> schemaColumns {&ageSchema, &citySchema};

    encoder.writeColumnHeaders(names, schemaColumns);
    takePayload(outBuf, header);

    for (const PersonChunk& chunk : chunks) {
        ColumnVector<Int64> ages;
        for (const Int64 age : chunk._ages) {
            ages.push_back(age);
        }

        ColumnVector<StringView> cities;
        for (const std::string_view city : chunk._cities) {
            cities.push_back(city);
        }

        const std::array<const Column*, 2> columns {&ages, &cities};
        const size_t rowCount = ages.size();

        EncodedChunk& encoded = encodedChunks.emplace_back();

        encoder.writeColumns(columns, 0, rowCount);
        takePayload(outBuf, encoded._chunk);

        encoder.writeChunkFooter(rowCount);
        takePayload(outBuf, encoded._footer);
    }
}

void decodeResponse(LocalMemory* memory,
                    net::proto::TuringValueStore* values,
                    std::span<const PersonChunk> chunks,
                    Dataframe* decoded) {
    std::string header;
    std::vector<EncodedChunk> encodedChunks;
    encodeResponse(chunks, header, encodedChunks);

    net::proto::TuringProtoInBuf inBuf(BUFFER_CAPACITY);
    net::proto::TuringSink sink(memory, values);
    net::proto::TuringResponseDecoder<net::proto::TuringSink> decoder(&inBuf, &sink, decoded, []() {});

    loadPayload(header, inBuf);
    decoder.onChunkHeader();

    for (size_t chunkIndex = 0; chunkIndex < encodedChunks.size(); chunkIndex++) {
        if (chunkIndex > 0) {
            decoded->clear();
        }

        const EncodedChunk& encoded = encodedChunks[chunkIndex];

        loadPayload(encoded._chunk, inBuf);
        decoder.onChunk();

        loadPayload(encoded._footer, inBuf);
        decoder.onEndChunk();
    }

    decoder.onEnd();
}

void readDecoded(const Dataframe* decoded,
                 std::vector<std::string>& columnNames,
                 std::vector<std::vector<std::string>>& rows) {
    std::vector<std::string> fillers;
    fillTheFreedHeap(fillers);

    QueryResultFormatter::appendHeader(columnNames, decoded);

    std::vector<std::string> rowValues;
    QueryResultFormatter::appendRows(rows, rowValues, decoded);
}

}

TEST(DecodedNamesOutliveDecoderTest, keepsTheNamesAndValuesOfAChunkAfterTheDecoderIsDestroyed) {
    LocalMemory memory;
    net::proto::TuringValueStore values;
    Dataframe decoded;

    const std::vector<PersonChunk> chunks {
        {{31, -7, 1024}, {"a city name longer than any small string buffer", "Paris", ""}},
    };
    decodeResponse(&memory, &values, chunks, &decoded);

    std::vector<std::string> columnNames;
    std::vector<std::vector<std::string>> rows;
    readDecoded(&decoded, columnNames, rows);

    const std::vector<std::string> expectedNames {std::string(AGE_NAME), std::string(CITY_NAME)};
    EXPECT_EQ(columnNames, expectedNames);

    const std::vector<std::vector<std::string>> expectedRows {
        {"31", "a city name longer than any small string buffer"},
        {"-7", "Paris"},
        {"1024", ""},
    };
    EXPECT_EQ(rows, expectedRows);
}

TEST(DecodedNamesOutliveDecoderTest, keepsOnlyTheRowsOfTheSecondChunkAfterAClear) {
    LocalMemory memory;
    net::proto::TuringValueStore values;
    Dataframe decoded;

    const std::vector<PersonChunk> chunks {
        {{31, -7, 1024}, {"a city name longer than any small string buffer", "Paris", ""}},
        {{65, 12}, {"Lyon", "another city name longer than any small string buffer"}},
    };
    decodeResponse(&memory, &values, chunks, &decoded);

    std::vector<std::string> columnNames;
    std::vector<std::vector<std::string>> rows;
    readDecoded(&decoded, columnNames, rows);

    EXPECT_EQ(decoded.size(), 2u);

    const std::vector<std::string> expectedNames {std::string(AGE_NAME), std::string(CITY_NAME)};
    EXPECT_EQ(columnNames, expectedNames);

    const std::vector<std::vector<std::string>> expectedRows {
        {"65", "Lyon"},
        {"12", "another city name longer than any small string buffer"},
    };
    EXPECT_EQ(rows, expectedRows);
}

TEST(DecodedNamesOutliveDecoderTest, keepsTheNamesOfAResponseWithNoChunk) {
    LocalMemory memory;
    net::proto::TuringValueStore values;
    Dataframe decoded;

    const std::vector<PersonChunk> noChunks;
    decodeResponse(&memory, &values, noChunks, &decoded);

    std::vector<std::string> columnNames;
    std::vector<std::vector<std::string>> rows;
    readDecoded(&decoded, columnNames, rows);

    const std::vector<std::string> expectedNames {std::string(AGE_NAME), std::string(CITY_NAME)};
    EXPECT_EQ(columnNames, expectedNames);
    EXPECT_EQ(decoded.size(), 2u);
    EXPECT_TRUE(rows.empty());
}
