#pragma once

#include <stdint.h>

#include <string_view>

namespace db {

class StatisticsFormat {
public:
    static constexpr std::string_view FORMAT_NAME = "turingdb-statistics";
    static constexpr uint64_t FORMAT_VERSION = 1;

    static constexpr std::string_view SCHEMA_SECTION = "schema";
    static constexpr std::string_view NODE_COUNTS_SECTION = "node_counts";
    static constexpr std::string_view EDGE_COUNTS_SECTION = "edge_counts";
    static constexpr std::string_view DEGREE_PRODUCTS_SECTION = "degree_products";
    static constexpr uint64_t SECTION_VERSION = 1;
};

}
