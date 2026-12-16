#include <gtest/gtest.h>

#include <stdint.h>

#include <array>
#include <span>
#include <string_view>

#include "Hash.h"

using namespace db;

namespace {

std::span<const uint8_t> bytesOf(std::string_view text) {
    return {reinterpret_cast<const uint8_t*>(text.data()), text.size()};
}

}

TEST(HashTest, hashBytesMatchesXXH3Reference) {
    std::array<uint8_t, 1000> longInput {};
    for (size_t index = 0; index < longInput.size(); index++) {
        longInput[index] = static_cast<uint8_t>(index * 31 + 7);
    }

    EXPECT_EQ(hashBytes({}), 0x2d06800538d394c2ULL);
    EXPECT_EQ(hashBytes(bytesOf("abc")), 0x78af5f94892f3950ULL);
    EXPECT_EQ(hashBytes(longInput), 0x989765d0ea7a5ecdULL);
}

TEST(HashTest, mixKeyBitsMatchesMurmur3Finalizer) {
    EXPECT_EQ(mixKeyBits(0), 0ULL);
    EXPECT_EQ(mixKeyBits(1), 0xb456bcfc34c2cb2cULL);
    EXPECT_EQ(mixKeyBits(42), 0x810879608e4259ccULL);
    EXPECT_EQ(mixKeyBits(UINT64_MAX), 0x64b5720b4b825f21ULL);
}
