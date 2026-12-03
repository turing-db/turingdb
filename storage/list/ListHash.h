#pragma once

#include <stddef.h>
#include <stdint.h>

#include <span>
#include <string_view>

#include "CellView.h"
#include "ID.h"
#include "ListView.h"
#include "metadata/DateTime.h"
#include "metadata/Duration.h"
#include "metadata/Point.h"

namespace db {

struct CustomBool;

/**
 * @brief Hashes a list by its elements, so two equal lists hash alike whichever buffer
 * built them - the hash counterpart of @ref operator==(ListView, ListView).
 */
size_t hashList(ListView list);
size_t hashCell(CellView element);

/// Hashes a number by its value, so an integer and a double that compare equal hash alike
size_t hashNumber(double value);

/// Hashes an embedding float by float, so two embeddings @ref EmbeddingEqual holds equal hash alike
size_t hashEmbedding(std::span<const float> embedding);

/// Hashes a value as @ref hashCell hashes a cell holding it
size_t hashScalar(int64_t value);
size_t hashScalar(uint64_t value);
size_t hashScalar(double value);
size_t hashScalar(CustomBool value);
size_t hashScalar(std::string_view value);
size_t hashScalar(NodeID value);
size_t hashScalar(EdgeID value);
size_t hashScalar(DateTime value);
size_t hashScalar(Duration value);
size_t hashScalar(Point value);

}
