#include "NLProgramListHandles.h"

using namespace db;

NLListTableResetData::NLListTableResetData(ListTable* table)
    : _table(table)
{
}

NLListTableResetData::~NLListTableResetData() {
}

NLListHandlesData::NLListHandlesData(const Column* lhs, const Column* rhs, Column* result, NLListHandlesFunction write, NLStepBuffers* stepBuffers)
    : _lhs(lhs),
    _rhs(rhs),
    _result(result),
    _write(write),
    _stepBuffers(stepBuffers)
{
}

NLListHandlesData::~NLListHandlesData() {
}

NLLayOutListsData::NLLayOutListsData(const Column* handles, Column* result, NLLayOutListsFunction layOut, NLStepBuffers* stepBuffers)
    : _handles(handles),
    _result(result),
    _layOut(layOut),
    _stepBuffers(stepBuffers)
{
}

NLLayOutListsData::~NLLayOutListsData() {
}
