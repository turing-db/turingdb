#pragma once

#include <string>
#include <string_view>
#include <type_traits>

namespace db {

class Column;

class NamedColumn {
public:
    NamedColumn(Column* column, std::string_view name);
    ~NamedColumn();

    Column* getColumn() const { return _column; }

    const std::string& getName() const { return _name; }

    template <typename T>
    requires std::is_base_of_v<Column, T>
    T* as() const {
        return dynamic_cast<T*>(_column);
    }

private:
    Column* _column {nullptr};
    std::string _name;
};

}
