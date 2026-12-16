#pragma once

#include <unordered_map>

#include "ID.h"

namespace db {

class PropertyCounts {
public:
    PropertyCounts();
    ~PropertyCounts();

    void add(PropertyTypeID ptID, size_t count);
    void subtract(const PropertyCounts& other);
    void clear();

    size_t getCount(PropertyTypeID ptID) const;

    const std::unordered_map<PropertyTypeID, size_t>& getCounts() const { return _counts; }

private:
    std::unordered_map<PropertyTypeID, size_t> _counts;
};

}
