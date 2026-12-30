#include "NLStepBuffers.h"

using namespace db;

NLStepBuffers::NLStepBuffers()
{
}

NLStepBuffers::~NLStepBuffers() {
}

QueryListBuffer& NLStepBuffers::listBuffer() {
    if (!_lists) {
        _lists = std::make_unique<QueryListBuffer>();
    }

    return *_lists;
}

MapBuffer<>& NLStepBuffers::mapBuffer() {
    if (!_maps) {
        _maps = std::make_unique<MapBuffer<>>();
    }

    return *_maps;
}

StringBuffer& NLStepBuffers::stringBuffer() {
    if (!_strings) {
        _strings = std::make_unique<StringBuffer>();
    }

    return *_strings;
}

NLValueStore& NLStepBuffers::valueStore() {
    if (!_values) {
        _values = std::make_unique<NLValueStore>();
    }

    return *_values;
}

ListSlotStorage& NLStepBuffers::listSlots() {
    if (!_listSlots) {
        _listSlots = std::make_unique<ListSlotStorage>();
    }

    return *_listSlots;
}

void NLStepBuffers::clear() {
    if (_lists) {
        _lists->clear();
    }

    if (_maps) {
        _maps->clear();
    }

    if (_strings) {
        _strings->clear();
    }

    if (_values) {
        _values->clear();
    }

    if (_listSlots) {
        _listSlots->clear();
    }
}

void NLStepBuffers::release() {
    if (_lists) {
        _lists->release();
    }

    if (_maps) {
        _maps->release();
    }

    if (_strings) {
        _strings->release();
    }

    if (_values) {
        _values->release();
    }

    if (_listSlots) {
        _listSlots->release();
    }

    _listLayoutWork.clear();
    _listLayoutWork.shrink_to_fit();
}
