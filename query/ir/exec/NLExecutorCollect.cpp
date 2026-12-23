#include "NLExecutor.h"

#include <algorithm>
#include <span>

#include "ID.h"
#include "columns/ColumnOptVector.h"
#include "columns/ColumnVector.h"
#include "CellOrder.h"
#include "CellUtils.h"
#include "list/ListWriteCursor.h"
#include "metadata/PropertyType.h"

#include "NLProgram.h"
#include "NLRuntimeProperty.h"
#include "NLColumnKernels.h"
#include "NLLoopSteps.h"
#include "NLTaggedCells.h"

#include "IRException.h"
#include "BioAssert.h"

using namespace db;

namespace {

template <typename Element, bool OWNS>
void appendRun(std::vector<Element>& valuesRaw,
               std::span<const Element> rows,
               NLValueStore::OwnedRun<Element>& ownedRun,
               NLValueStore& store) {
    if constexpr (OWNS) {
        const size_t base = valuesRaw.size();
        valuesRaw.resize(base + rows.size());

        std::transform(rows.begin(),
                       rows.end(),
                       valuesRaw.begin() + base,
                       [&](const Element& element) { return ownedRun.own(store, element); });
    } else {
        valuesRaw.insert(valuesRaw.end(), rows.begin(), rows.end());
    }
}

template <bool OWNS, typename Element>
Element collectedValue(NLValueStore::OwnedRun<Element>& ownedRun, NLValueStore& store, const Element& value) {
    if constexpr (OWNS) {
        return ownedRun.own(store, value);
    } else {
        return value;
    }
}

template <bool OWNS>
CellView collectedPath(NLValueStore& store, const GraphPath& path) {
    ListBuffer<>::ListItemVariant item {PathView {path.getIDs()}};

    if constexpr (OWNS) {
        return store.ownCell(item);
    } else {
        return store.cellOf(item);
    }
}

size_t collectedValueCount(const NLCollectedGroups& valueGroups, size_t begin, size_t count) {
    size_t valueCount = 0;
    for (size_t group = begin; group < begin + count; group++) {
        valueCount += valueGroups.getValueCount(group);
    }

    return valueCount;
}

// The lists of the groups in [begin, begin + count) are written one after another into
// @param region, each a run of it; writeValue writes the value at a buffer position
template <typename WriteValue>
void writeGroupLists(const NLCollectedGroups& valueGroups,
                     size_t begin,
                     size_t count,
                     ListView region,
                     std::vector<ListView>& outputRaw,
                     WriteValue&& writeValue) {
    outputRaw.resize(count);

    size_t firstElement = 0;
    for (size_t index = 0; index < count; index++) {
        const size_t group = begin + index;
        const size_t valueCount = valueGroups.getValueCount(group);

        for (size_t valueIndex = 0; valueIndex < valueCount; valueIndex++) {
            writeValue(valueGroups.getPosition(group, valueIndex));
        }

        outputRaw[index] = region.slice(firstElement, valueCount);
        firstElement += valueCount;
    }
}

// Append a chunk's present values to the flat value buffer, recording the group of each.
// A null value is skipped (Cypher collect ignores nulls). The flat buffer holds the
// collected type's primitive; the input is its nullable value chunk.
template <typename Primitive, bool OWNS, bool ROW_TAGS>
void collectFold(Column* values,
                 const Column* input,
                 const std::vector<size_t>& groups,
                 NLCollectedGroups& valueGroups,
                 const NLGroupDistinctTally* distinct,
                 NLValueStore& store) {
    auto& valuesRaw = static_cast<ColumnVector<Primitive>*>(values)->getRaw();
    const ColumnOptVector<Primitive>* typedInput = static_cast<const ColumnOptVector<Primitive>*>(input);
    const std::vector<Primitive>& inputValues = typedInput->getValues();
    const std::span<const size_t> rowGroups {groups};
    NLValueStore::OwnedRun<Primitive> ownedRun;

    typedInput->forEachPresentRun(0, inputValues.size(), [&](size_t first, size_t last) {
        const size_t rowCount = last - first;

        appendRun<Primitive, OWNS>(valuesRaw, std::span {inputValues}.subspan(first, rowCount), ownedRun, store);
        valueGroups.addRows<ROW_TAGS>(rowGroups, first, rowCount);
    });
}

// Append this step's values a group has not collected yet - collect(DISTINCT x). A value
// repeated within its group is dropped rather than buffered a second time, so the list is
// the group's distinct values in first-seen order.
template <typename Primitive, bool OWNS>
void collectFoldDistinct(Column* values,
                         const Column* input,
                         const std::vector<size_t>& groups,
                         NLCollectedGroups& valueGroups,
                         const NLGroupDistinctTally* distinct,
                         NLValueStore& store) {
    auto& valuesRaw = static_cast<ColumnVector<Primitive>*>(values)->getRaw();
    const ColumnOptVector<Primitive>* typedInput = static_cast<const ColumnOptVector<Primitive>*>(input);
    const std::vector<Primitive>& inputValues = typedInput->getValues();
    NLValueStore::OwnedRun<Primitive> ownedRun;

    typedInput->forEachPresentRun(0, inputValues.size(), [&](size_t first, size_t last) {
        for (size_t row = first; row < last; row++) {
            if (!distinct->isNew(row)) {
                continue;
            }
            valuesRaw.push_back(collectedValue<OWNS>(ownedRun, store, inputValues[row]));
            valueGroups.addValue(groups[row]);
        }
    });
}

// The cell sibling of collectFold, for a chunk holding a value in every row: every row of
// the input joins its group's list.
template <typename Cell, bool OWNS, bool ROW_TAGS>
void collectCellFold(Column* values,
                     const Column* input,
                     const std::vector<size_t>& groups,
                     NLCollectedGroups& valueGroups,
                     const NLGroupDistinctTally* distinct,
                     NLValueStore& store) {
    auto& valuesRaw = static_cast<ColumnVector<Cell>*>(values)->getRaw();
    const auto& inputRaw = static_cast<const ColumnVector<Cell>*>(input)->getRaw();
    NLValueStore::OwnedRun<Cell> ownedRun;

    appendRun<Cell, OWNS>(valuesRaw, inputRaw, ownedRun, store);
    valueGroups.addRows<ROW_TAGS>(groups, 0, inputRaw.size());
}

// The ID sibling of collectFold: an entity an OPTIONAL MATCH did not match is an invalid
// ID, which is how a null entity is spelled, so it is dropped the way collectFold drops an
// absent optional rather than collected as the value 2^64-1.
template <typename IDType, bool ROW_TAGS>
void collectValidIDFold(Column* values,
                        const Column* input,
                        const std::vector<size_t>& groups,
                        NLCollectedGroups& valueGroups,
                        const NLGroupDistinctTally* distinct,
                        NLValueStore& store) {
    auto& valuesRaw = static_cast<ColumnVector<IDType>*>(values)->getRaw();
    const auto& inputRaw = static_cast<const ColumnVector<IDType>*>(input)->getRaw();

    const auto isValid = [](const IDType id) { return id.isValid(); };
    const std::span<const size_t> rowGroups {groups};

    auto runEnd = inputRaw.begin();
    while (runEnd != inputRaw.end()) {
        const auto runBegin = std::find_if(runEnd, inputRaw.end(), isValid);
        runEnd = std::find_if_not(runBegin, inputRaw.end(), isValid);

        const size_t firstRow = static_cast<size_t>(runBegin - inputRaw.begin());
        const size_t rowCount = static_cast<size_t>(runEnd - runBegin);

        valuesRaw.insert(valuesRaw.end(), runBegin, runEnd);
        valueGroups.addRows<ROW_TAGS>(rowGroups, firstRow, rowCount);
    }
}

// The ID sibling of collectFoldDistinct: an entity repeated within its group joins the
// list once, keyed by the ID's underlying integer, and the null an unmatched pattern left
// is no key of its own.
template <typename IDType>
void collectValidIDFoldDistinct(Column* values,
                                const Column* input,
                                const std::vector<size_t>& groups,
                                NLCollectedGroups& valueGroups,
                                const NLGroupDistinctTally* distinct,
                                NLValueStore& store) {
    auto& valuesRaw = static_cast<ColumnVector<IDType>*>(values)->getRaw();
    const auto& inputRaw = static_cast<const ColumnVector<IDType>*>(input)->getRaw();

    for (size_t row = 0; row < inputRaw.size(); row++) {
        if (!inputRaw[row].isValid()) {
            continue;
        }

        const size_t group = groups[row];

        if (!distinct->isNew(row)) {
            continue;
        }
        valuesRaw.push_back(inputRaw[row]);
        valueGroups.addValue(group);
    }
}

// The path sibling of collectValidIDFold: the path an OPTIONAL MATCH left where its pattern
// missed holds no node, which is how a null path is spelled, so it is dropped. A kept path is
// put in the store as a tagged cell, so its lists emit as a type-erased collect's do.
template <bool OWNS, bool ROW_TAGS>
void collectPathFold(Column* values,
                     const Column* input,
                     const std::vector<size_t>& groups,
                     NLCollectedGroups& valueGroups,
                     const NLGroupDistinctTally* distinct,
                     NLValueStore& store) {
    auto& valuesRaw = static_cast<ColumnVector<CellView>*>(values)->getRaw();
    const std::vector<GraphPath>& inputRaw = static_cast<const ColumnVector<GraphPath>*>(input)->getRaw();

    for (size_t row = 0; row < inputRaw.size(); row++) {
        const GraphPath& path = inputRaw[row];
        if (path.isNull()) {
            continue;
        }

        valuesRaw.push_back(collectedPath<OWNS>(store, path));
        valueGroups.addRow<ROW_TAGS>(groups, row);
    }
}

template <bool OWNS>
void collectPathFoldDistinct(Column* values,
                             const Column* input,
                             const std::vector<size_t>& groups,
                             NLCollectedGroups& valueGroups,
                             const NLGroupDistinctTally* distinct,
                             NLValueStore& store) {
    auto& valuesRaw = static_cast<ColumnVector<CellView>*>(values)->getRaw();
    const std::vector<GraphPath>& inputRaw = static_cast<const ColumnVector<GraphPath>*>(input)->getRaw();

    for (size_t row = 0; row < inputRaw.size(); row++) {
        const GraphPath& path = inputRaw[row];
        if (path.isNull()) {
            continue;
        }

        const size_t group = groups[row];

        if (!distinct->isNew(row)) {
            continue;
        }

        valuesRaw.push_back(collectedPath<OWNS>(store, path));
        valueGroups.addValue(group);
    }
}

// The type-erased sibling of collectFold: a tagged cell is there in every row, but one
// tagged null is the null Cypher's collect drops, so only the rest join the group's list.
template <bool OWNS, bool ROW_TAGS>
void collectTaggedFold(Column* values,
                       const Column* input,
                       const std::vector<size_t>& groups,
                       NLCollectedGroups& valueGroups,
                       const NLGroupDistinctTally* distinct,
                       NLValueStore& store) {
    auto& valuesRaw = static_cast<ColumnVector<CellView>*>(values)->getRaw();
    const std::vector<CellView>& inputRaw = static_cast<const ColumnVector<CellView>*>(input)->getRaw();
    NLValueStore::OwnedRun<CellView> ownedRun;

    for (size_t row = 0; row < inputRaw.size(); row++) {
        const std::optional<CellView> element = presentCell(inputRaw[row]);
        if (!element) {
            continue;
        }
        valuesRaw.push_back(collectedValue<OWNS>(ownedRun, store, *element));
        valueGroups.addRow<ROW_TAGS>(groups, row);
    }
}

// The dedup sibling: a tagged cell keys by the value its tag names, so the same number
// reached under two tags keys once - the ordering rules read these cells the same way.
template <bool OWNS>
void collectTaggedFoldDistinct(Column* values,
                               const Column* input,
                               const std::vector<size_t>& groups,
                               NLCollectedGroups& valueGroups,
                               const NLGroupDistinctTally* distinct,
                               NLValueStore& store) {
    auto& valuesRaw = static_cast<ColumnVector<CellView>*>(values)->getRaw();
    const std::vector<CellView>& inputRaw = static_cast<const ColumnVector<CellView>*>(input)->getRaw();
    NLValueStore::OwnedRun<CellView> ownedRun;

    for (size_t row = 0; row < inputRaw.size(); row++) {
        const std::optional<CellView> element = presentCell(inputRaw[row]);
        if (!element) {
            continue;
        }

        const size_t group = groups[row];

        if (!distinct->isNew(row)) {
            continue;
        }
        valuesRaw.push_back(collectedValue<OWNS>(ownedRun, store, *element));
        valueGroups.addValue(group);
    }
}

// The type-erased sibling of collectListEmit: a list is the views of the cells the fold kept,
// in the store or where they outlive the collect's block.
void collectTaggedListEmit(const Column* values,
                           const NLCollectedGroups& valueGroups,
                           size_t begin,
                           size_t count,
                           ListBuffer<>& listBuffer,
                           Column* output) {
    const auto& valuesRaw = static_cast<const ColumnVector<CellView>*>(values)->getRaw();
    auto& outputRaw = static_cast<ColumnVector<ListView>*>(output)->getRaw();

    const size_t elementCount = collectedValueCount(valueGroups, begin, count);
    ListWriteCursor cursor = listBuffer.reserveViews(elementCount);

    writeGroupLists(valueGroups, begin, count, cursor.getView(), outputRaw, [&](size_t position) {
        cursor.writeView(valuesRaw[position]);
    });
}

// The sibling of collectValidIDFoldDistinct for a chunk holding a value in every row. Two
// lists or maps are the same value when their elements are, so a cell keys by the container
// serialized element by element rather than by its view's own span, which two equal
// containers never share.
template <typename Container, bool OWNS>
void collectContainerFoldDistinct(Column* values,
                                  const Column* input,
                                  const std::vector<size_t>& groups,
                                  NLCollectedGroups& valueGroups,
                                  const NLGroupDistinctTally* distinct,
                                  NLValueStore& store) {
    auto& valuesRaw = static_cast<ColumnVector<Container>*>(values)->getRaw();
    const auto& inputRaw = static_cast<const ColumnVector<Container>*>(input)->getRaw();
    NLValueStore::OwnedRun<Container> ownedRun;

    for (size_t row = 0; row < inputRaw.size(); row++) {
        const size_t group = groups[row];

        if (!distinct->isNew(row)) {
            continue;
        }
        valuesRaw.push_back(collectedValue<OWNS>(ownedRun, store, inputRaw[row]));
        valueGroups.addValue(group);
    }
}

// The nullable siblings of collectCellFold and collectContainerFoldDistinct for a list or a
// map chunk: a row an OPTIONAL MATCH left with no container is dropped, as collectFold drops
// an absent optional, so the buffer they fill is a plain container column either way.
template <typename Container, bool OWNS, bool ROW_TAGS>
void collectOptContainerFold(Column* values,
                             const Column* input,
                             const std::vector<size_t>& groups,
                             NLCollectedGroups& valueGroups,
                             const NLGroupDistinctTally* distinct,
                             NLValueStore& store) {
    auto& valuesRaw = static_cast<ColumnVector<Container>*>(values)->getRaw();
    const ColumnOptVector<Container>* typedInput = static_cast<const ColumnOptVector<Container>*>(input);
    const std::vector<Container>& inputValues = typedInput->getValues();
    const std::span<const size_t> rowGroups {groups};
    NLValueStore::OwnedRun<Container> ownedRun;

    typedInput->forEachPresentRun(0, inputValues.size(), [&](size_t first, size_t last) {
        const size_t rowCount = last - first;

        appendRun<Container, OWNS>(valuesRaw, std::span {inputValues}.subspan(first, rowCount), ownedRun, store);
        valueGroups.addRows<ROW_TAGS>(rowGroups, first, rowCount);
    });
}

template <typename Container, bool OWNS>
void collectOptContainerFoldDistinct(Column* values,
                                     const Column* input,
                                     const std::vector<size_t>& groups,
                                     NLCollectedGroups& valueGroups,
                                     const NLGroupDistinctTally* distinct,
                                     NLValueStore& store) {
    auto& valuesRaw = static_cast<ColumnVector<Container>*>(values)->getRaw();
    const ColumnOptVector<Container>* typedInput = static_cast<const ColumnOptVector<Container>*>(input);
    const std::vector<Container>& inputValues = typedInput->getValues();
    NLValueStore::OwnedRun<Container> ownedRun;

    typedInput->forEachPresentRun(0, inputValues.size(), [&](size_t first, size_t last) {
        for (size_t row = first; row < last; row++) {
            if (!distinct->isNew(row)) {
                continue;
            }
            valuesRaw.push_back(collectedValue<OWNS>(ownedRun, store, inputValues[row]));
            valueGroups.addValue(groups[row]);
        }
    });
}

// Emit a chunk of unwound values (nl.unwind_collect): for each flat-buffer position this chunk
// covers, write the present value into the nullable value output. collect dropped
// nulls, so every emitted element is present.
template <typename Primitive>
void unwindCollectValueEmit(const Column* values,
                     const ColumnVector<size_t>* positions,
                     Column* output) {
    const auto& valuesRaw = static_cast<const ColumnVector<Primitive>*>(values)->getRaw();
    ColumnOptVector<Primitive>* typedOutput = static_cast<ColumnOptVector<Primitive>*>(output);
    const auto& positionsRaw = positions->getRaw();

    resetValidityForRowWrites(typedOutput, positionsRaw.size());
    std::vector<Primitive>& outputRaw = typedOutput->getValues();

    for (size_t row = 0; row < positionsRaw.size(); row++) {
        outputRaw[row] = valuesRaw[positionsRaw[row]];
    }
}

// Emit a chunk of per-group lists (nl.collect): the values of each group in [begin, begin+count)
// are written into the list buffer, and the group's ListView is stored in the list output.
template <typename Primitive>
void collectListEmit(const Column* values,
                     const NLCollectedGroups& valueGroups,
                     size_t begin,
                     size_t count,
                     ListBuffer<>& listBuffer,
                     Column* output) {
    const auto& valuesRaw = static_cast<const ColumnVector<Primitive>*>(values)->getRaw();
    auto& outputRaw = static_cast<ColumnVector<ListView>*>(output)->getRaw();

    const size_t elementCount = collectedValueCount(valueGroups, begin, count);
    ListWriteCursor cursor = listBuffer.reserveList(elementCount, elementCount * sizeof(Primitive));

    writeGroupLists(valueGroups, begin, count, cursor.getView(), outputRaw, [&](size_t position) {
        cursor.writeValue(TypeToCellTag<Primitive>::Tag, valuesRaw[position]);
    });
}

// Invoke handler with the element a collect of a nullable chunk of @param kind buffers: a
// scalar, an embedding, a schema ID or a list. A map collects through handlers of its own.
template <typename Handler>
void dispatchCollectedChunkKind(NLChunkKind kind, Handler&& handler) {
    switch (kind) {
        case NLChunkKind::EdgeTypeID:
            return handler.template operator()<EdgeTypeID>();
        break;

        case NLChunkKind::LabelID:
            return handler.template operator()<LabelID>();
        break;

        case NLChunkKind::PropertyTypeID:
            return handler.template operator()<PropertyTypeID>();
        break;

        case NLChunkKind::ValueTypeCode:
            return handler.template operator()<ValueType>();
        break;

        case NLChunkKind::Int64:
            return handler.template operator()<types::Int64::Primitive>();
        break;

        case NLChunkKind::UInt64:
            return handler.template operator()<types::UInt64::Primitive>();
        break;

        case NLChunkKind::Double:
            return handler.template operator()<types::Double::Primitive>();
        break;

        case NLChunkKind::Bool:
            return handler.template operator()<types::Bool::Primitive>();
        break;

        case NLChunkKind::String:
            return handler.template operator()<types::String::Primitive>();
        break;

        case NLChunkKind::Embedding:
            return handler.template operator()<types::Embedding::Primitive>();
        break;

        case NLChunkKind::List:
            return handler.template operator()<ListView>();
        break;

        case NLChunkKind::DateTime:
            return handler.template operator()<types::DateTime::Primitive>();
        break;

        case NLChunkKind::Duration:
            return handler.template operator()<types::Duration::Primitive>();
        break;

        case NLChunkKind::Point:
            return handler.template operator()<types::Point::Primitive>();
        break;

        case NLChunkKind::Map:
        case NLChunkKind::NodeID:
        case NLChunkKind::EdgeID:
        case NLChunkKind::LabelSetID:
        case NLChunkKind::Path:
        case NLChunkKind::PathRef:
        case NLChunkKind::ListRef:
            throw IRException("collect does not support this value type");
        break;
    }

    bioassert(false, "Unknown NLChunkKind");
}

// The fold @param pick names for OWNS and ROW_TAGS, which @param owns and @param rowTags say
template <typename Pick>
NLCollectFoldFunction foldFor(bool owns, bool rowTags, Pick&& pick) {
    if (owns && rowTags) {
        return pick.template operator()<true, true>();
    } else if (owns) {
        return pick.template operator()<true, false>();
    } else if (rowTags) {
        return pick.template operator()<false, true>();
    } else {
        return pick.template operator()<false, false>();
    }
}

// The dedup folds never take row tags: which of a group's equal values is kept depends on the
// order the values come in
template <typename Element>
NLCollectFoldFunction cellFoldFor(bool distinctValues, bool owns, bool rowTags) {
    if (distinctValues) {
        return owns ? &collectContainerFoldDistinct<Element, true> : &collectContainerFoldDistinct<Element, false>;
    } else {
        return foldFor(owns, rowTags, []<bool OWNS, bool ROW_TAGS>() { return &collectCellFold<Element, OWNS, ROW_TAGS>; });
    }
}

template <typename Container>
NLCollectFoldFunction optContainerFoldFor(bool distinctValues, bool owns, bool rowTags) {
    if (distinctValues) {
        return owns ? &collectOptContainerFoldDistinct<Container, true> : &collectOptContainerFoldDistinct<Container, false>;
    } else {
        return foldFor(owns, rowTags, []<bool OWNS, bool ROW_TAGS>() { return &collectOptContainerFold<Container, OWNS, ROW_TAGS>; });
    }
}

NLCollectFoldFunction taggedFoldFor(bool distinctValues, bool owns, bool rowTags) {
    if (distinctValues) {
        return owns ? &collectTaggedFoldDistinct<true> : &collectTaggedFoldDistinct<false>;
    } else {
        return foldFor(owns, rowTags, []<bool OWNS, bool ROW_TAGS>() { return &collectTaggedFold<OWNS, ROW_TAGS>; });
    }
}

NLCollectFoldFunction pathFoldFor(bool distinctValues, bool owns, bool rowTags) {
    if (distinctValues) {
        return owns ? &collectPathFoldDistinct<true> : &collectPathFoldDistinct<false>;
    } else {
        return foldFor(owns, rowTags, []<bool OWNS, bool ROW_TAGS>() { return &collectPathFold<OWNS, ROW_TAGS>; });
    }
}

// The fold and the list emit an entity collect of this ID reads. The list emits through
// the value path's template - its elements are the IDs the fold appended - so there is
// no entity emit of its own.
template <typename IDType>
void selectCollectIDHandlers(bool distinctValues,
                             bool rowTags,
                             NLCollectFoldFunction& fold,
                             NLCollectListEmitFunction& listEmit) {
    if (distinctValues) {
        fold = &collectValidIDFoldDistinct<IDType>;
    } else if (rowTags) {
        fold = &collectValidIDFold<IDType, true>;
    } else {
        fold = &collectValidIDFold<IDType, false>;
    }

    listEmit = &collectListEmit<IDType>;
}

}

void NLExecutor::runCollectReset(NLExecutionContext* context, NLFunctionData* data) {
    const NLCollectResetData* reset = static_cast<NLCollectResetData*>(data);
    reset->getState()->reset();
}

void NLExecutor::runTaggedCollectReset(NLExecutionContext* context, NLFunctionData* data) {
    NLCollectState* state = static_cast<NLCollectResetData*>(data)->getState();
    state->reset();
    state->clearRowTags();
}

void NLExecutor::runTaggedCollectUpdate(NLExecutionContext* context, NLFunctionData* data) {
    NLCollectUpdateData* update = static_cast<NLCollectUpdateData*>(data);
    NLCollectState* state = update->getState();
    const ColumnVector<uint64_t>* rowTags = update->getRowTags();

    for (NLCollectState::ValueColumn& valueColumn : state->valueColumns()) {
        valueColumn._groups.bindRowTags(rowTags->getRaw().data());
    }

    runCollectUpdate(context, data);
    state->noteRowTags(rowTags);
}

void NLExecutor::runCollectRestoreStepOrder(NLExecutionContext* context, NLFunctionData* data) {
    static_cast<NLCollectResetData*>(data)->getState()->restoreStepOrder();
}

void NLExecutor::runCollectUpdate(NLExecutionContext* context, NLFunctionData* data) {
    NLCollectUpdateData* update = static_cast<NLCollectUpdateData*>(data);
    NLCollectState* state = update->getState();
    state->bindInputs(update->getInputs());

    NLGroupTable& groupTable = state->groupTable();
    const std::vector<NLGroupTable::KeyColumn>& keyColumns = groupTable.keyColumns();
    std::vector<NLCollectState::ValueColumn>& valueColumns = state->valueColumns();

    // Every column is row-aligned. With grouping keys the first key sizes this step's
    // rows; ungrouped (no key), the first collected value column sizes it.
    const size_t rowCount = keyColumns.empty() ? valueColumns.front()._input->size()
                                               : keyColumns.front()._input->size();

    // That alignment is this step's precondition, not a property of the op's types:
    // the group assignment is computed once per key row, then indexed by the fold as it
    // walks the value column, so a column of another length appends values to the wrong
    // group - or, when the value column is the longer one, reads past the assignments
    // entirely. Generated IR places the update where every column is bound together, so
    // a mismatch here means malformed IR.
    for (const NLGroupTable::KeyColumn& keyColumn : keyColumns) {
        bioassert(keyColumn._input->size() == rowCount,
                  "nl.collect_update grouping keys must be row-aligned");
    }

    for (const NLCollectState::ValueColumn& valueColumn : valueColumns) {
        bioassert(valueColumn._input->size() == rowCount,
                  "nl.collect_update value columns must be row-aligned with the grouping keys");
    }

    NLGroupAggregates& aggregates = state->aggregates();
    for (const NLGroupAggregates::Aggregate& aggregate : aggregates.getAggregates()) {
        bioassert(aggregate._input->size() == rowCount,
                  "nl.collect_update aggregate inputs must be row-aligned with the grouping keys");
    }

    if (rowCount == 0) {
        return;
    }

    groupTable.assign(rowCount);

    const size_t groupCount = groupTable.getGroupCount();
    const ColumnVector<size_t>* rowGroups = groupTable.getRowGroupColumn();
    const std::vector<size_t>& groupIndices = rowGroups->getRaw();

    // Append this step's present values, each with its group.
    for (NLCollectState::ValueColumn& valueColumn : valueColumns) {
        if (valueColumn._distinct) {
            valueColumn._distinct->assign(rowGroups, valueColumn._input);
        }

        valueColumn._fold(valueColumn._buffer,
                          valueColumn._input,
                          groupIndices,
                          valueColumn._groups,
                          valueColumn._distinct,
                          state->collectedValues());
    }

    // The reductions taken over the same groups fold beside the list, off the group
    // assignment computed once above, exactly as nl.group_aggregate_update folds them.
    aggregates.grow(groupCount);
    aggregates.fold(rowGroups);
    aggregates.compactValues();
}

NLCollectFoldFunction NLExecutor::selectCollectFold(NLChunkKind kind, bool owns, bool rowTags) {
    NLCollectFoldFunction selected = nullptr;
    dispatchCollectedChunkKind(kind, [&]<typename Element>() {
        selected = foldFor(owns, rowTags, []<bool OWNS, bool ROW_TAGS>() { return &collectFold<Element, OWNS, ROW_TAGS>; });
    });

    return selected;
}

// The collect(DISTINCT x) fold for a column of this kind: collect's own domain, with each of
// a group's values buffered once
NLCollectFoldFunction NLExecutor::selectCollectDistinctFold(NLChunkKind kind, bool owns) {
    NLCollectFoldFunction selected = nullptr;
    dispatchCollectedChunkKind(kind, [&]<typename Element>() {
        selected = owns ? &collectFoldDistinct<Element, true> : &collectFoldDistinct<Element, false>;
    });

    return selected;
}

NLUnwindCollectValueEmitFunction NLExecutor::selectUnwindCollectValueEmit(NLChunkKind kind) {
    NLUnwindCollectValueEmitFunction selected = nullptr;
    dispatchCollectedChunkKind(kind, [&]<typename Element>() { selected = &unwindCollectValueEmit<Element>; });

    return selected;
}

NLCollectListEmitFunction NLExecutor::selectCollectListEmit(NLChunkKind kind) {
    NLCollectListEmitFunction selected = nullptr;
    dispatchCollectedChunkKind(kind, [&]<typename Element>() { selected = &collectListEmit<Element>; });

    return selected;
}

void NLExecutor::selectCollectPlainHandlers(NLChunkKind kind,
                                            bool distinctValues,
                                            bool owns,
                                            bool rowTags,
                                            NLCollectFoldFunction& fold,
                                            NLCollectListEmitFunction& listEmit) {
    switch (kind) {
        case NLChunkKind::NodeID:
            return selectCollectIDHandlers<NodeID>(distinctValues, rowTags, fold, listEmit);
        break;

        case NLChunkKind::EdgeID:
            return selectCollectIDHandlers<EdgeID>(distinctValues, rowTags, fold, listEmit);
        break;

        default:
            return dispatchCollectedChunkKind(kind, [&]<typename Element>() {
                fold = cellFoldFor<Element>(distinctValues, owns, rowTags);
                listEmit = &collectListEmit<Element>;
            });
        break;
    }
}

// A list cell is present in every row, so it folds with no null to drop; only the dedup
// differs, keying on the elements rather than on the cell.
template <typename Container>
void NLExecutor::selectCollectContainerHandlers(bool distinctValues,
                                                bool owns,
                                                bool rowTags,
                                                NLCollectFoldFunction& fold,
                                                NLCollectListEmitFunction& listEmit) {
    fold = cellFoldFor<Container>(distinctValues, owns, rowTags);
    listEmit = &collectListEmit<Container>;
}

template <typename Container>
void NLExecutor::selectCollectOptContainerHandlers(bool distinctValues,
                                                   bool owns,
                                                   bool rowTags,
                                                   NLCollectFoldFunction& fold,
                                                   NLCollectListEmitFunction& listEmit) {
    fold = optContainerFoldFor<Container>(distinctValues, owns, rowTags);
    listEmit = &collectListEmit<Container>;
}

template void NLExecutor::selectCollectContainerHandlers<ListView>(bool distinctValues,
                                                                   bool owns,
                                                                   bool rowTags,
                                                                   NLCollectFoldFunction& fold,
                                                                   NLCollectListEmitFunction& listEmit);
template void NLExecutor::selectCollectContainerHandlers<MapView>(bool distinctValues,
                                                                  bool owns,
                                                                  bool rowTags,
                                                                  NLCollectFoldFunction& fold,
                                                                  NLCollectListEmitFunction& listEmit);
template void NLExecutor::selectCollectOptContainerHandlers<ListView>(bool distinctValues,
                                                                      bool owns,
                                                                      bool rowTags,
                                                                      NLCollectFoldFunction& fold,
                                                                      NLCollectListEmitFunction& listEmit);
template void NLExecutor::selectCollectOptContainerHandlers<MapView>(bool distinctValues,
                                                                     bool owns,
                                                                     bool rowTags,
                                                                     NLCollectFoldFunction& fold,
                                                                     NLCollectListEmitFunction& listEmit);

// A type-erased cell carries its own type, so the fold drops the ones tagged null and the
// emit writes each survivor back under the type its tag names.
void NLExecutor::selectCollectTaggedHandlers(bool distinctValues,
                                             bool owns,
                                             bool rowTags,
                                             NLCollectFoldFunction& fold,
                                             NLCollectListEmitFunction& listEmit) {
    fold = taggedFoldFor(distinctValues, owns, rowTags);
    listEmit = &collectTaggedListEmit;
}

void NLExecutor::selectCollectPathHandlers(bool distinctValues,
                                           bool owns,
                                           bool rowTags,
                                           NLCollectFoldFunction& fold,
                                           NLCollectListEmitFunction& listEmit) {
    fold = pathFoldFor(distinctValues, owns, rowTags);
    listEmit = &collectTaggedListEmit;
}

void NLExecutor::runUnwindCollectLoop(NLExecutionContext* context, NLFunctionData* data) {
    NLUnwindCollectLoopData* loopData = static_cast<NLUnwindCollectLoopData*>(data);
    NLCollectState* state = loopData->getState();

    const size_t chunkSize = context->getChunkSize();
    const NLStmtContainer* loopBody = loopData->getStmts();

    NLGroupTable& groupTable = state->groupTable();
    NLCollectState::ValueColumn& unwound = state->unwoundColumn();
    const size_t totalGroups = groupTable.getGroupCount();

    const size_t valueCount = unwound._buffer->size();
    NLCollectedGroups& valueGroups = unwound._groups;
    valueGroups.sort(totalGroups, valueCount);

    ColumnVector<size_t>* groupIndices = loopData->getGroupIndices();
    ColumnVector<size_t>* positions = loopData->getPositions();
    std::vector<size_t>& groupIndicesRaw = groupIndices->getRaw();
    std::vector<size_t>& positionsRaw = positions->getRaw();

    // Walk every (group, element) pair in group order. currentGroup / indexInGroup is
    // the cursor into that flattened sequence; an empty group (all values null) is a run
    // of no row - matching UNWIND of an empty list.
    size_t currentGroup = 0;
    size_t indexInGroup = 0;
    size_t emitted = 0;

    while (emitted < valueCount) {
        const size_t rowCount = std::min(chunkSize, valueCount - emitted);
        groupIndicesRaw.resize(rowCount);
        positionsRaw.resize(rowCount);

        size_t row = 0;
        while (row < rowCount) {
            const size_t groupValueCount = valueGroups.getValueCount(currentGroup);
            const size_t runLength = std::min(groupValueCount - indexInGroup, rowCount - row);

            std::fill_n(groupIndicesRaw.begin() + row, runLength, currentGroup);
            valueGroups.copyPositions(currentGroup, indexInGroup, runLength, positionsRaw.data() + row);

            row += runLength;
            indexInGroup += runLength;

            if (indexInGroup == groupValueCount) {
                indexInGroup = 0;
                currentGroup++;
            }
        }

        emitted += rowCount;

        // The key values repeat once per element (gather by the per-row group index);
        // the element values come from the flat buffer at this chunk's positions.
        groupTable.gatherKeys(groupIndices);

        unwound._unwindCollectEmit(unwound._buffer, positions, unwound._output);

        runBody(context, loopBody);
    }
}

void NLExecutor::runTaggedUnwindCollectLoop(NLExecutionContext* context, NLFunctionData* data) {
    static_cast<NLUnwindCollectLoopData*>(data)->getState()->applyEmissionOrder();
    runUnwindCollectLoop(context, data);
}

void NLExecutor::runTaggedCollectLoop(NLExecutionContext* context, NLFunctionData* data) {
    static_cast<NLCollectLoopData*>(data)->getState()->applyEmissionOrder();
    runCollectLoop(context, data);
}

void NLExecutor::runCollectLoop(NLExecutionContext* context, NLFunctionData* data) {
    NLCollectLoopData* loopData = static_cast<NLCollectLoopData*>(data);
    NLCollectState* state = loopData->getState();

    NLGroupTable& groupTable = state->groupTable();
    const size_t totalGroups = groupTable.getGroupCount();
    const size_t chunkSize = context->getChunkSize();
    const NLStmtContainer* loopBody = loopData->getStmts();

    NLGroupAggregates& aggregates = state->aggregates();
    NLStepBuffers* const stepBuffers = loopData->getStepBuffers();

    for (NLCollectState::ValueColumn& valueColumn : state->valueColumns()) {
        valueColumn._groups.sort(totalGroups, valueColumn._buffer->size());
    }

    // Re-chunk the groups: each step slices the next chunk of key values from the key
    // buffers and materializes one list cell per group (a ListView over that group's
    // run in the list buffer), then runs the body. A grouped collect over no row has no
    // group, so the body runs zero times and it emits nothing; an ungrouped collect
    // always carries the single group the reset created, so it emits exactly one row -
    // holding the empty list when no value was folded.
    for (size_t offset = 0; offset < totalGroups; offset += chunkSize) {
        const size_t stepGroups = std::min(chunkSize, totalGroups - offset);

        groupTable.emitKeys(offset, stepGroups);
        stepBuffers->clear();

        for (NLCollectState::ValueColumn& valueColumn : state->valueColumns()) {
            valueColumn._listEmit(valueColumn._buffer,
                                  valueColumn._groups,
                                  offset,
                                  stepGroups,
                                  stepBuffers->listBuffer(),
                                  valueColumn._output);
        }

        aggregates.emit(offset, stepGroups, stepBuffers);

        runBody(context, loopBody);
    }
}
