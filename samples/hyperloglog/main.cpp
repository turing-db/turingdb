#include <stdint.h>
#include <stdlib.h>
#include <math.h>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <random>
#include <string>
#include <vector>

#include "HyperLogLog.h"
#include "NLKeyHash.h"

using namespace db;

namespace {

constexpr size_t VALUE_COUNT = 10'000'000;
constexpr uint64_t VALUE_RANGE = 1ULL << 23;
constexpr uint64_t SEED = 42;
constexpr size_t READ_BATCH_SIZE = 1 << 16;
constexpr size_t BUCKET_COUNT = 1024;

void writeRandomValues(const std::string& path) {
    std::mt19937_64 generator(SEED);
    std::uniform_int_distribution<uint64_t> distribution(0, VALUE_RANGE - 1);

    std::vector<uint64_t> values(VALUE_COUNT);
    for (uint64_t& value : values) {
        value = distribution(generator);
    }

    std::ofstream file(path, std::ios::binary);
    file.write(reinterpret_cast<const char*>(values.data()), values.size() * sizeof(uint64_t));
}

void printHeader() {
    std::cout << std::setw(12) << "inserted"
              << std::setw(12) << "exact"
              << std::setw(12) << "estimate"
              << std::setw(12) << "error %" << '\n';
}

void printRow(size_t inserted, size_t exact, size_t estimate) {
    const double error = 100.0 * (static_cast<double>(estimate) - static_cast<double>(exact)) / static_cast<double>(exact);

    std::cout << std::setw(12) << inserted
              << std::setw(12) << exact
              << std::setw(12) << estimate
              << std::setw(12) << std::fixed << std::setprecision(3) << error << '\n';
}

}

int main(int argc, char** argv) {
    const std::string path = argc > 1 ? argv[1] : "hyperloglog_values.bin";

    writeRandomValues(path);
    std::cout << "Wrote " << VALUE_COUNT << " values in [0, " << VALUE_RANGE << ") to " << path << '\n';
    std::cout << "Expected standard error: " << 100.0 * 1.04 / sqrt(static_cast<double>(BUCKET_COUNT)) << "%\n\n";

    std::ifstream file(path, std::ios::binary);
    if (!file) {
        std::cerr << "Cannot open " << path << '\n';
        return EXIT_FAILURE;
    }

    HyperLogLog hyperLogLog;
    std::vector<bool> seen(VALUE_RANGE, false);
    std::vector<uint64_t> batch(READ_BATCH_SIZE);
    size_t inserted = 0;
    size_t exact = 0;
    size_t nextCheckpoint = 10;

    printHeader();

    while (file) {
        file.read(reinterpret_cast<char*>(batch.data()), batch.size() * sizeof(uint64_t));
        const size_t readCount = file.gcount() / sizeof(uint64_t);

        for (size_t index = 0; index < readCount; index++) {
            const uint64_t value = batch[index];
            hyperLogLog.insertHash(mixKeyBits(value));

            if (!seen[value]) {
                seen[value] = true;
                exact++;
            }

            inserted++;
            if (inserted == nextCheckpoint) {
                printRow(inserted, exact, hyperLogLog.getDistinct());
                nextCheckpoint *= 10;
            }
        }
    }

    if (inserted != VALUE_COUNT) {
        std::cerr << "Read " << inserted << " values, expected " << VALUE_COUNT << '\n';
        return EXIT_FAILURE;
    }

    if (inserted * 10 != nextCheckpoint) {
        printRow(inserted, exact, hyperLogLog.getDistinct());
    }

    return EXIT_SUCCESS;
}
