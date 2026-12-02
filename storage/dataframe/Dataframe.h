#pragma once

#include <optional>
#include <ostream>
#include <span>
#include <string_view>
#include <vector>

#include "NamedColumn.h"

namespace db {

class Dataframe {
public:
    Dataframe();

    Dataframe(const Dataframe&) = delete;
    Dataframe& operator=(const Dataframe&) = delete;

    ~Dataframe();

    size_t size() const { return _columns.size(); }
    void clear();

    size_t getLogicalRowCount() const;

    // States the row count outright, for a frame whose columns cannot imply it. This concerns
    // frames derived from the network protocol that only contain ColumnConsts.
    void setRowCount(size_t rowCount) { _declaredRowCount = rowCount; }
    size_t getDeclaredRowCount() const { return _declaredRowCount.value_or(0); }

    std::span<const NamedColumn> cols() const { return _columns; }

    Column* operator[](size_t index) const { return _columns[index].getColumn(); }

    void addColumn(Column* column, std::string_view name);

    void dump(std::ostream& out) const;

private:
    std::vector<NamedColumn> _columns;
    std::optional<size_t> _declaredRowCount;
};

}
