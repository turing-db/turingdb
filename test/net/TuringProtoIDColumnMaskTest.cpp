#include <gtest/gtest.h>

#include <stdint.h>
#include <array>
#include <span>
#include <string>

#include "TuringProtoEncoder.h"
#include "TuringProtoHeaders.h"
#include "TuringProtoOutBuf.h"
#include "ID.h"
#include "columns/ColumnVector.h"

using namespace db;

namespace {

constexpr size_t LARGE_BUFFER_SIZE = 1 << 20;

constexpr std::array<size_t, 7> ROW_COUNTS {1, 63, 64, 65, 128, 129, 65537};

constexpr std::array<size_t, 4> OFFSETS {0, 1, 63, 64};

enum class InvalidPattern {
    None,
    AtWordEdges,
    Scattered,
    All,
};

constexpr std::array<InvalidPattern, 4> INVALID_PATTERNS {
    InvalidPattern::None,
    InvalidPattern::AtWordEdges,
    InvalidPattern::Scattered,
    InvalidPattern::All,
};

bool isInvalidRow(InvalidPattern pattern, size_t row) {
    switch (pattern) {
        case InvalidPattern::None:
            return false;
        break;
        case InvalidPattern::AtWordEdges:
            return row % 64 == 0 || row % 64 == 63;
        break;
        case InvalidPattern::Scattered:
            return row % 3 == 1 || row % 64 == 62;
        break;
        case InvalidPattern::All:
            return true;
        break;
    }

    return false;
}

template <typename IDType>
void makeColumn(InvalidPattern pattern, size_t rowCount, ColumnVector<IDType>& column) {
    for (size_t row = 0; row < rowCount; row++) {
        if (isInvalidRow(pattern, row)) {
            column.push_back(IDType {});
        } else {
            column.push_back(IDType {row * 11 + 5});
        }
    }
}

void appendWord(std::string& out, uint64_t word) {
    for (size_t byte = 0; byte < sizeof(word); byte++) {
        out.push_back(static_cast<char>((word >> (8 * byte)) & 0xFF));
    }
}

template <typename IDType>
void expectedWireBytes(std::span<const IDType> rows, std::string& out) {
    const net::proto::WireSize rowCount = static_cast<net::proto::WireSize>(rows.size());
    out.append(reinterpret_cast<const char*>(&rowCount), sizeof(rowCount));

    const size_t wordCount = (rows.size() + 63) / 64;
    for (size_t wordIndex = 0; wordIndex < wordCount; wordIndex++) {
        uint64_t word = 0;
        for (size_t bit = 0; bit < 64; bit++) {
            const size_t row = wordIndex * 64 + bit;
            if (row < rows.size() && rows[row].isValid()) {
                word |= uint64_t {1} << bit;
            }
        }
        appendWord(out, word);
    }

    for (const IDType& id : rows) {
        appendWord(out, id.getValue());
    }
}

void encodeColumn(const Column* column, size_t offset, size_t rowCount, std::string& out) {
    net::proto::TuringProtoOutBuf outBuf(LARGE_BUFFER_SIZE);
    outBuf.setOnBufferFullCallBack([&outBuf, &out]() {
        out.append(outBuf.data(), outBuf.size());
        outBuf.reset();
    });

    net::proto::TuringProtoEncoder encoder(&outBuf);
    const std::array<const Column*, 1> columns {column};
    encoder.writeColumns(columns, offset, rowCount);

    out.append(outBuf.data(), outBuf.size());
}

template <typename IDType>
void checkEveryShape() {
    for (const InvalidPattern pattern : INVALID_PATTERNS) {
        for (const size_t rowCount : ROW_COUNTS) {
            ColumnVector<IDType> column;
            makeColumn<IDType>(pattern, rowCount, column);
            const std::span<const IDType> rows(column.data(), column.size());

            for (const size_t offset : OFFSETS) {
                if (offset >= rowCount) {
                    continue;
                }

                const size_t remainingRowCount = rowCount - offset;
                const std::array<size_t, 3> windowRowCounts {remainingRowCount,
                                                             remainingRowCount - 1,
                                                             remainingRowCount / 2};

                for (const size_t windowRowCount : windowRowCounts) {
                    if (windowRowCount == 0) {
                        continue;
                    }

                    SCOPED_TRACE(::testing::Message() << "pattern=" << static_cast<int>(pattern)
                                                      << " rowCount=" << rowCount
                                                      << " offset=" << offset
                                                      << " windowRowCount=" << windowRowCount);

                    std::string expected;
                    expectedWireBytes<IDType>(rows.subspan(offset, windowRowCount), expected);

                    std::string encoded;
                    encodeColumn(&column, offset, windowRowCount, encoded);
                    ASSERT_EQ(encoded.size(), expected.size());
                    EXPECT_EQ(encoded, expected);
                }
            }
        }
    }
}

}

TEST(TuringProtoIDColumnMaskTest, NodeIDs) {
    checkEveryShape<NodeID>();
}

TEST(TuringProtoIDColumnMaskTest, EdgeIDs) {
    checkEveryShape<EdgeID>();
}
