#pragma once

#include <stddef.h>
#include <span>
#include <vector>

namespace db {

class DBPassSelection {
public:
    DBPassSelection();
    ~DBPassSelection();

    void disablePosition(size_t position);
    void setBisectLimit(size_t limit);

    bool selectsEveryPass() const;
    bool isSelected(size_t position) const;

    std::span<const size_t> getDisabledPositions() const { return _disabledPositions; }
    size_t getBisectLimit() const { return _bisectLimit; }

private:
    std::vector<size_t> _disabledPositions;
    size_t _bisectLimit {0};
};

}
