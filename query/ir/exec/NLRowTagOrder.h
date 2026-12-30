#pragma once

#include <stddef.h>
#include <stdint.h>

#include <span>
#include <vector>

namespace db {

// The row tags of the rows an accumulator collected over one step, each the position of the
// input row its row came from, and the order that reads the rows back by tag: the rows of
// one tag stay in the order they were collected. The order is a counting sort, whose passes
// walk the tags forward when each branch handed its rows over in tag order.
class NLRowTagOrder {
public:
    NLRowTagOrder();
    ~NLRowTagOrder();

    size_t getRowCount() const { return _tags.size(); }

    // The tags of the rows just collected
    void append(std::span<const uint64_t> tags);

    // The collected rows in the order of their tags. Empty when that is the order they were
    // collected in.
    std::span<const size_t> rowsByTag();

    void clear();
    void release();
    bool holdsChunks() const;

private:
    std::vector<uint64_t> _tags;
    std::vector<size_t> _rowsByTag;
    std::vector<size_t> _tagStarts;
    uint64_t _lastTag {0};
    uint64_t _tagCount {0};
    bool _collectedInTagOrder {true};
    bool _rowsByTagBuilt {false};
};

}
