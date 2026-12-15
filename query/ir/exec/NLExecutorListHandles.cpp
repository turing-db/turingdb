#include "NLExecutor.h"

#include <stdint.h>
#include <optional>
#include <vector>

#include "ID.h"
#include "columns/ColumnOptVector.h"
#include "columns/ColumnVector.h"
#include "list/ListTable.h"
#include "metadata/PropertyNull.h"

#include "NLProgram.h"
#include "NLStepBuffers.h"

using namespace db;

namespace {

// The handle row @param row of a column of handles holds, none where the row is null
template <bool NULLABLE>
std::optional<uint64_t> handleAt(const Column* handles, size_t row) {
    if constexpr (NULLABLE) {
        const ColumnOptVector<ListRef>* typedHandles = static_cast<const ColumnOptVector<ListRef>*>(handles);
        if (!typedHandles->isValid(row)) {
            return std::nullopt;
        }

        return typedHandles->getValue(row).getValue();
    } else {
        return (*static_cast<const ColumnVector<ListRef>*>(handles))[row].getValue();
    }
}

template <bool NULLABLE>
void writeListRefs(const NLListHandlesData* data) {
    NLStepBuffers* const stepBuffers = data->getStepBuffers();
    ListStepSlots& slots = stepBuffers->listSlots();
    ListTable* const table = stepBuffers->getListTable();

    if constexpr (NULLABLE) {
        const ColumnOptVector<ListView>* lists = static_cast<const ColumnOptVector<ListView>*>(data->getLhs());
        ColumnOptVector<ListRef>* result = static_cast<ColumnOptVector<ListRef>*>(data->getResult());

        result->assignRows(lists->size(), [lists, &slots, table](size_t row) -> std::optional<ListRef> {
            if (!lists->isValid(row)) {
                return std::nullopt;
            }

            return ListRef(slots.flat(lists->getValue(row), table));
        });
    } else {
        const std::vector<ListView>& lists = static_cast<const ColumnVector<ListView>*>(data->getLhs())->getRaw();
        std::vector<ListRef>& resultRaw = static_cast<ColumnVector<ListRef>*>(data->getResult())->getRaw();
        resultRaw.resize(lists.size());

        for (size_t row = 0; row < lists.size(); row++) {
            resultRaw[row] = ListRef(slots.flat(lists[row], table));
        }
    }
}

template <bool LHS_NULLABLE, bool RHS_NULLABLE>
void writeJoinedLists(const NLListHandlesData* data) {
    NLStepBuffers* const stepBuffers = data->getStepBuffers();
    ListStepSlots& slots = stepBuffers->listSlots();
    ListTable* const table = stepBuffers->getListTable();

    const Column* const lhs = data->getLhs();
    const Column* const rhs = data->getRhs();
    const size_t rowCount = lhs->size();

    if constexpr (LHS_NULLABLE || RHS_NULLABLE) {
        ColumnOptVector<ListRef>* result = static_cast<ColumnOptVector<ListRef>*>(data->getResult());

        result->assignRows(rowCount, [lhs, rhs, &slots, table](size_t row) -> std::optional<ListRef> {
            const std::optional<uint64_t> left = handleAt<LHS_NULLABLE>(lhs, row);
            const std::optional<uint64_t> right = handleAt<RHS_NULLABLE>(rhs, row);
            if (!left || !right) {
                return std::nullopt;
            }

            return ListRef(slots.join(*left, *right, table));
        });
    } else {
        const std::vector<ListRef>& lefts = static_cast<const ColumnVector<ListRef>*>(lhs)->getRaw();
        const std::vector<ListRef>& rights = static_cast<const ColumnVector<ListRef>*>(rhs)->getRaw();
        std::vector<ListRef>& resultRaw = static_cast<ColumnVector<ListRef>*>(data->getResult())->getRaw();
        resultRaw.resize(rowCount);

        for (size_t row = 0; row < rowCount; row++) {
            resultRaw[row] = ListRef(slots.join(lefts[row].getValue(), rights[row].getValue(), table));
        }
    }
}

template <bool NULLABLE>
void layOutHandles(const NLLayOutListsData* data) {
    NLStepBuffers* const stepBuffers = data->getStepBuffers();
    QueryListBuffer& listBuffer = stepBuffers->listBuffer();
    std::vector<uint64_t>& work = stepBuffers->listLayoutWork();
    const Column* const handles = data->getHandles();

    if constexpr (NULLABLE) {
        ColumnOptVector<ListView>* result = static_cast<ColumnOptVector<ListView>*>(data->getResult());

        result->assignRows(handles->size(), [handles, &listBuffer, &work](size_t row) -> std::optional<ListView> {
            const std::optional<uint64_t> handle = handleAt<true>(handles, row);
            if (!handle) {
                return std::nullopt;
            }

            return ListTable::layOut(*handle, listBuffer, work);
        });
    } else {
        const std::vector<ListRef>& handlesRaw = static_cast<const ColumnVector<ListRef>*>(handles)->getRaw();
        std::vector<ListView>& resultRaw = static_cast<ColumnVector<ListView>*>(data->getResult())->getRaw();
        resultRaw.resize(handlesRaw.size());

        for (size_t row = 0; row < handlesRaw.size(); row++) {
            resultRaw[row] = ListTable::layOut(handlesRaw[row].getValue(), listBuffer, work);
        }
    }
}

// The map item of the list row @param row's handle names, laid out into the map's step buffers
template <bool NULLABLE>
MapBuffer<>::MapItemVariant listRefMapItem(const Column* input, size_t row, NLStepBuffers* stepBuffers) {
    const std::optional<uint64_t> handle = handleAt<NULLABLE>(input, row);
    if (!handle) {
        return MapBuffer<>::MapItemVariant {PropertyNull {}};
    }

    return MapBuffer<>::MapItemVariant {ListTable::layOut(*handle, stepBuffers->listBuffer(), stepBuffers->listLayoutWork())};
}

}

void NLExecutor::runListTableReset(NLExecutionContext*, NLFunctionData* data) {
    static_cast<NLListTableResetData*>(data)->getTable()->clear();
}

void NLExecutor::runListHandles(NLExecutionContext*, NLFunctionData* data) {
    const NLListHandlesData* handles = static_cast<NLListHandlesData*>(data);

    handles->getStepBuffers()->clear();
    handles->getWrite()(handles);
}

void NLExecutor::runLayOutLists(NLExecutionContext*, NLFunctionData* data) {
    const NLLayOutListsData* layOut = static_cast<NLLayOutListsData*>(data);

    layOut->getStepBuffers()->clear();
    layOut->getLayOut()(layOut);
}

NLListHandlesFunction NLExecutor::selectListRefs(bool listsAreNullable) {
    return listsAreNullable ? &writeListRefs<true> : &writeListRefs<false>;
}

NLListHandlesFunction NLExecutor::selectJoinLists(bool lhsIsNullable, bool rhsIsNullable) {
    if (lhsIsNullable && rhsIsNullable) {
        return &writeJoinedLists<true, true>;
    } else if (lhsIsNullable) {
        return &writeJoinedLists<true, false>;
    } else if (rhsIsNullable) {
        return &writeJoinedLists<false, true>;
    }

    return &writeJoinedLists<false, false>;
}

NLLayOutListsFunction NLExecutor::selectLayOutLists(bool handlesAreNullable) {
    return handlesAreNullable ? &layOutHandles<true> : &layOutHandles<false>;
}

NLMapValueReadFunction NLExecutor::selectListRefMapValueRead(bool handlesAreNullable) {
    return handlesAreNullable ? &listRefMapItem<true> : &listRefMapItem<false>;
}
