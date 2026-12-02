#include "NamedColumn.h"

using namespace db;

NamedColumn::NamedColumn(Column* column, std::string_view name)
    : _column(column),
    _name(name)
{
}

NamedColumn::~NamedColumn() {
}
