#include "IRViewSource.h"

using namespace db;

ViewSourceCallSites::ViewSourceCallSites()
{
}

ViewSourceCallSites::~ViewSourceCallSites() {
}

void ViewSourceCallSites::clear() {
    _calls.clear();
    _function = nullptr;
    _knowsCalls = false;
}

void ViewSourceCallSites::markFilled(mlir::Operation* function, bool knowsCalls) {
    _function = function;
    _knowsCalls = knowsCalls;
}

void ViewSourceCallSites::addCall(mlir::Operation* body, mlir::Operation* call) {
    _calls[body].push_back(call);
}

llvm::ArrayRef<mlir::Operation*> ViewSourceCallSites::getCalls(mlir::Operation* body) const {
    const auto calls = _calls.find(body);
    if (calls == _calls.end()) {
        return {};
    }

    return calls->second;
}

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
