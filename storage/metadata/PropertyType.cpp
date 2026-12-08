#include "PropertyType.h"

#include <math.h>
#include <algorithm>

using namespace db;

bool DoubleEqual::operator()(double a, double b) const noexcept {
    return a == b || (isnan(a) && isnan(b));
}

size_t DoubleHash::operator()(double value) const noexcept {
    return hashNumber(value);
}

bool EmbeddingEqual::operator()(types::Embedding::Primitive a, types::Embedding::Primitive b) const noexcept {
    return std::ranges::equal(a, b, DoubleEqual {});
}

bool EmbeddingIEEEEqual::operator()(types::Embedding::Primitive a, types::Embedding::Primitive b) const noexcept {
    return std::ranges::equal(a, b);
}
