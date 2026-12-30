#include "PropertySketches.h"

using namespace db;

void PropertySketch::insertHash(uint64_t hash) {
    _distinctValues.insertHash(hash);
    _mostCommonValues.insertHash(hash);
}

void PropertySketch::keepMostCommonValues() {
    _mostCommonValues.keepMostCommon(MostCommonValues::KEPT_COUNT, MostCommonValues::PART_MINIMUM_COUNT);
}

size_t PropertySketch::estimateCount(uint64_t hash) const {
    return _mostCommonValues.estimateCount(hash, _distinctValues.getDistinct());
}
