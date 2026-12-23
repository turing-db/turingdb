#include "IRViewSource.h"

using namespace db;

ViewSource::ViewSource()
{
}

ViewSource::~ViewSource() {
}

void ViewSource::setItself() {
    _kind = Kind::Itself;
    _values.clear();
}

void ViewSource::setProgram() {
    _kind = Kind::Program;
    _values.clear();
}

void ViewSource::setGraphRead() {
    _kind = Kind::GraphRead;
    _values.clear();
}

void ViewSource::setOperands() {
    _kind = Kind::Operands;
    _values.clear();
}

void ViewSource::setListsOf(mlir::Value lists) {
    _kind = Kind::ListsOf;
    _values.clear();
    _values.push_back(lists);
}

void ViewSource::setBuffer(mlir::Operation* buffer, bool passesThrough) {
    _kind = Kind::Buffer;
    _values.clear();
    _buffer = buffer;
    _passesThrough = passesThrough;
}

void ViewSource::setCallers() {
    _kind = Kind::Callers;
    _values.clear();
}

void ViewSource::addValue(mlir::Value value) {
    _values.push_back(value);
}

#include "IRViewSource.cpp.inc"
