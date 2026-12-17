#pragma once

#include <stdint.h>
#include <memory>
#include <vector>

#include "buffers/StringBuffer.h"
#include "list/ListBuffer.h"
#include "list/ListTable.h"
#include "map/MapBuffer.h"

#include "NLValueStore.h"

namespace db {

// The buffers one op builds the strings, lists, maps and list handles of a run in. They are
// emptied when the op runs again, so they hold one run's values rather than every row the
// query evaluated: an op keeping values longer copies them, list handles included, into an
// NLValueStore of its own. Each buffer is created on first use.
class NLStepBuffers {
public:
    NLStepBuffers();
    ~NLStepBuffers();

    QueryListBuffer& listBuffer();
    MapBuffer<>& mapBuffer();
    StringBuffer& stringBuffer();
    NLValueStore& valueStore();
    ListSlotStorage& listSlots();

    // The handles a layout of a join has yet to walk
    std::vector<uint64_t>& listLayoutWork() { return _listLayoutWork; }

    void clear();

    // Empty the buffers as clear() does, then free the slots and values they hold
    void release();

private:
    std::unique_ptr<QueryListBuffer> _lists;
    std::unique_ptr<MapBuffer<>> _maps;
    std::unique_ptr<StringBuffer> _strings;
    std::unique_ptr<NLValueStore> _values;
    std::unique_ptr<ListSlotStorage> _listSlots;
    std::vector<uint64_t> _listLayoutWork;
};

}
