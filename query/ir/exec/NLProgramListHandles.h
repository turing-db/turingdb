#pragma once

#include "NLFunctionData.h"

namespace db {

class Column;
class ListTable;
class NLStepBuffers;

// Empties the program's list table, once at the start of the run
class NLListTableResetData : public NLFunctionData {
public:
    explicit NLListTableResetData(ListTable* table);
    ~NLListTableResetData() override;

    ListTable* getTable() const { return _table; }

private:
    ListTable* _table {nullptr};
};

class NLListHandlesData;

// Writes the handles of an nl.list_refs or an nl.join_lists into its result, selected during
// translation for the nullability of the operands
using NLListHandlesFunction = void (*)(const NLListHandlesData* data);

// nl.list_refs and nl.join_lists data: the operand columns, the column of handles, and the
// step buffers the slots are written in
class NLListHandlesData : public NLFunctionData {
public:
    NLListHandlesData(const Column* lhs, const Column* rhs, Column* result, NLListHandlesFunction write, NLStepBuffers* stepBuffers);
    ~NLListHandlesData() override;

    const Column* getLhs() const { return _lhs; }
    const Column* getRhs() const { return _rhs; }
    Column* getResult() const { return _result; }
    NLListHandlesFunction getWrite() const { return _write; }
    NLStepBuffers* getStepBuffers() const { return _stepBuffers; }

private:
    const Column* _lhs {nullptr};
    const Column* _rhs {nullptr};
    Column* _result {nullptr};
    NLListHandlesFunction _write {nullptr};
    NLStepBuffers* _stepBuffers {nullptr};
};

class NLLayOutListsData;

// Lays out the lists a column of handles names, selected during translation for its
// nullability
using NLLayOutListsFunction = void (*)(const NLLayOutListsData* data);

// nl.lay_out_lists data
class NLLayOutListsData : public NLFunctionData {
public:
    NLLayOutListsData(const Column* handles, Column* result, NLLayOutListsFunction layOut, NLStepBuffers* stepBuffers);
    ~NLLayOutListsData() override;

    const Column* getHandles() const { return _handles; }
    Column* getResult() const { return _result; }
    NLLayOutListsFunction getLayOut() const { return _layOut; }
    NLStepBuffers* getStepBuffers() const { return _stepBuffers; }

private:
    const Column* _handles {nullptr};
    Column* _result {nullptr};
    NLLayOutListsFunction _layOut {nullptr};
    NLStepBuffers* _stepBuffers {nullptr};
};

}
