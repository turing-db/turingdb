#pragma once

#include <stddef.h>
#include <stdint.h>
#include <string.h>
#include <bit>

#if defined(__AVX2__)
#include <immintrin.h>
#endif

namespace db {

// Packs 64 bytes, one per row, into the bits of a word: byte i is bit i
class BitPacking {
public:
    // Mask bytes are each 0x00 or 0xFF, as a SIMD comparison leaves them
    [[gnu::always_inline]] static uint64_t packMaskBytes(const uint8_t* masks) {
#if defined(__AVX2__)
        const __m256i low = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(masks));
        const __m256i high = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(masks + 32));

        return gatherHighBits(low, high);
#else
        return gatherLowBits(masks);
#endif
    }

    // Flag bytes are each 0 or 1, as a bool is
    [[gnu::always_inline]] static uint64_t packFlagBytes(const uint8_t* flags) {
#if defined(__AVX2__)
        const __m256i low = _mm256_slli_epi16(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(flags)), 7);
        const __m256i high = _mm256_slli_epi16(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(flags + 32)), 7);

        return gatherHighBits(low, high);
#else
        return gatherLowBits(flags);
#endif
    }

private:
    static_assert(std::endian::native == std::endian::little, "A group of eight bytes is read as a little-endian word");

    // Multiplying eight bytes of 0 or 1 by this gathers byte i at bit 56 + i, carry-free
    static constexpr uint64_t GATHER_BYTE_BITS = 0x0102040810204080;
    static constexpr uint64_t LOW_BIT_OF_EACH_BYTE = 0x0101010101010101;

    [[gnu::always_inline]] static uint64_t gatherLowBits(const uint8_t* bytes) {
        uint64_t word = 0;

        for (size_t group = 0; group < 8; group++) {
            uint64_t eight = 0;
            memcpy(&eight, bytes + group * 8, sizeof(eight));
            word |= (((eight & LOW_BIT_OF_EACH_BYTE) * GATHER_BYTE_BITS) >> 56) << (group * 8);
        }

        return word;
    }

#if defined(__AVX2__)
    [[gnu::always_inline]] static uint64_t gatherHighBits(__m256i low, __m256i high) {
        const uint64_t lowBits = static_cast<uint32_t>(_mm256_movemask_epi8(low));
        const uint64_t highBits = static_cast<uint32_t>(_mm256_movemask_epi8(high));

        return lowBits | (highBits << 32);
    }
#endif
};

}
