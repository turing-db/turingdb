#include "PropertyCounts.h"

#include "BioAssert.h"

using namespace db;

PropertyCounts::PropertyCounts()
{
}

PropertyCounts::~PropertyCounts() {
}

void PropertyCounts::add(PropertyTypeID ptID, size_t count) {
    if (count == 0) {
        return;
    }

    _counts[ptID] += count;
}

void PropertyCounts::subtract(const PropertyCounts& other) {
    for (const auto& [ptID, count] : other._counts) {
        const auto it = _counts.find(ptID);
        bioassert(it != _counts.end() && it->second >= count, "Subtracting more property entries than the counts hold");

        it->second -= count;
    }
}

void PropertyCounts::clear() {
    _counts.clear();
}

size_t PropertyCounts::getCount(PropertyTypeID ptID) const {
    const auto it = _counts.find(ptID);
    if (it == _counts.end()) {
        return 0;
    }

    return it->second;
}
