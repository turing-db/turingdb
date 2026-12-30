#include "NLRowTagOrder.h"

#include <algorithm>
#include <numeric>

using namespace db;

NLRowTagOrder::NLRowTagOrder() {
}

NLRowTagOrder::~NLRowTagOrder() {
}

void NLRowTagOrder::append(std::span<const uint64_t> tags) {
    for (const uint64_t tag : tags) {
        _collectedInTagOrder = _collectedInTagOrder && tag >= _lastTag;
        _lastTag = tag;
        _tagCount = std::max(_tagCount, tag + 1);
    }

    _tags.insert(_tags.end(), tags.begin(), tags.end());
    _rowsByTagBuilt = false;
}

std::span<const size_t> NLRowTagOrder::rowsByTag() {
    if (_collectedInTagOrder) {
        return {};
    } else if (_rowsByTagBuilt) {
        return _rowsByTag;
    }

    _tagStarts.assign(_tagCount + 1, 0);
    for (const uint64_t tag : _tags) {
        _tagStarts[tag + 1]++;
    }

    std::partial_sum(_tagStarts.begin(), _tagStarts.end(), _tagStarts.begin());

    _rowsByTag.resize(_tags.size());
    for (size_t row = 0; row < _tags.size(); row++) {
        _rowsByTag[_tagStarts[_tags[row]]++] = row;
    }

    _rowsByTagBuilt = true;

    return _rowsByTag;
}

void NLRowTagOrder::clear() {
    _tags.clear();
    _lastTag = 0;
    _tagCount = 0;
    _collectedInTagOrder = true;
    _rowsByTagBuilt = false;
}

void NLRowTagOrder::release() {
    clear();
    _tags.shrink_to_fit();

    _rowsByTag.clear();
    _rowsByTag.shrink_to_fit();
    _tagStarts.clear();
    _tagStarts.shrink_to_fit();
}

bool NLRowTagOrder::holdsChunks() const {
    return _tags.capacity() != 0 || _rowsByTag.capacity() != 0 || _tagStarts.capacity() != 0;
}
