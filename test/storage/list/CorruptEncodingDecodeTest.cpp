#include <gtest/gtest.h>

#include <stdint.h>
#include <string.h>
#include <cstddef>
#include <vector>

#include "CellTag.h"
#include "list/EncodedList.h"
#include "list/ListContainer.h"
#include "map/EncodedMap.h"
#include "map/MapContainer.h"

#include "FatalException.h"

using namespace db;

namespace {

std::vector<std::byte> encodeCountOnly(uint64_t count) {
    std::vector<std::byte> bytes(sizeof(uint64_t));
    memcpy(bytes.data(), &count, sizeof(uint64_t));
    return bytes;
}

}

TEST(CorruptEncodingDecodeTest, aCorruptListIsAnInternalError) {
    const EncodedList encoded(encodeCountOnly(1));

    ListContainer container;
    EXPECT_THROW(encoded.decodeInto(container), FatalException);
}

TEST(CorruptEncodingDecodeTest, aCorruptMapIsAnInternalError) {
    const EncodedMap encoded(encodeCountOnly(1));

    MapContainer container;
    EXPECT_THROW(encoded.decodeInto(container), FatalException);
}
