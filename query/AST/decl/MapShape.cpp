#include "MapShape.h"

#include <algorithm>

#include "CypherAST.h"

using namespace db;

MapShape::MapShape() {
}

MapShape::~MapShape() {
}

MapShape* MapShape::create(CypherAST* ast) {
    MapShape* shape = new MapShape();
    ast->addMapShape(shape);

    return shape;
}

void MapShape::addField(std::string_view name, const ExprType& type) {
    _fields.push_back(Field {name, type});
}

const MapShape::Field* MapShape::findField(std::string_view name) const {
    const auto fieldIt = std::ranges::find(_fields, name, &Field::_name);

    return fieldIt != _fields.end() ? &*fieldIt : nullptr;
}
