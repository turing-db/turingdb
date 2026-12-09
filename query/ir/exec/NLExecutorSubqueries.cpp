#include "NLExecutor.h"

#include <stdint.h>
#include <algorithm>
#include <numeric>
#include <span>

#include "columns/ColumnVector.h"
#include "metadata/PropertyType.h"

#include "NLProgram.h"
#include "NLRuntimeProperty.h"
#include "NLColumnKernels.h"
#include "NLLoopSteps.h"

#include "BioAssert.h"

using namespace db;

namespace {

// The step row an untagged mark, tally or collect answers for: the position its row chunk
// holds, or the single row of the step when it has none
uint64_t untaggedRow(const ColumnVector<uint64_t>* row) {
    return row ? row->getRaw().front() : 0;
}

// The tag holds each row's position, so the body carries it the way it carries any other
// column and reads the row each of its rows belongs to off it. Nothing else writes the tag,
// so its rows already hold their positions and a step writes only the rows it adds.
void extendRowTag(ColumnVector<uint64_t>* tag, size_t rowCount) {
    std::vector<uint64_t>& tagRaw = tag->getRaw();
    const size_t taggedRows = std::min(tagRaw.size(), rowCount);

    tagRaw.resize(rowCount);
    std::iota(tagRaw.begin() + taggedRows, tagRaw.end(), uint64_t {taggedRows});
}

// The rows of the input rows nothing matched: their own values in the columns the pattern
// joined onto, and null in the ones the pattern binds
void layOutMissedRows(const std::vector<NLOptionalDrainLoopData::DrainColumn>& columns, std::span<const size_t> missed) {
    for (const NLOptionalDrainLoopData::DrainColumn& column : columns) {
        if (column._input) {
            column._gather(column._input, missed, column._output);
        } else {
            column._fillNull(column._output, missed.size());
        }
    }
}

}

void NLExecutor::runRowTags(NLExecutionContext* context, NLFunctionData* data) {
    const NLRowTagsData* rowTags = static_cast<const NLRowTagsData*>(data);
    extendRowTag(rowTags->getTag(), rowTags->getRows()->size());
}

void NLExecutor::runRowListsReset(NLExecutionContext* context, NLFunctionData* data) {
    NLRowListsResetData* reset = static_cast<NLRowListsResetData*>(data);

    // No cardinality chunk: nothing was in flight where the lists are read, which is the
    // single empty row Cypher starts from
    const Column* const cardinality = reset->getCardinality();
    const size_t rowCount = cardinality ? cardinality->size() : 1;

    reset->getState()->reset(rowCount);
    extendRowTag(reset->getTag(), rowCount);
}

void NLExecutor::runRowListsCollect(NLExecutionContext* context, NLFunctionData* data) {
    NLRowListsCollectData* collect = static_cast<NLRowListsCollectData*>(data);

    NLRowListsState* state = collect->getState();
    const Column* const value = collect->getValue();
    const NLListItemReadFunction valueRead = collect->getValueRead();
    NLStepBuffers* const memory = collect->getStepBuffers();
    memory->clear();

    const ColumnVector<uint64_t>* const tag = collect->getTag();

    if (!tag) {
        const uint64_t row = untaggedRow(collect->getRow());

        for (size_t match = 0; match < value->size(); match++) {
            ListBuffer<>::ListItemVariant item = valueRead(value, match, memory);
            state->stage(row, item);
        }

        return;
    }

    const std::vector<uint64_t>& tagRaw = tag->getRaw();

    bioassert(value->size() == tagRaw.size(),
              "Yielded value of a row lists body is not row-aligned with its row tags.");

    for (size_t match = 0; match < tagRaw.size(); match++) {
        ListBuffer<>::ListItemVariant item = valueRead(value, match, memory);
        state->stage(tagRaw[match], item);
    }
}

void NLExecutor::runRowListsResult(NLExecutionContext* context, NLFunctionData* data) {
    NLRowListsResultData* result = static_cast<NLRowListsResultData*>(data);

    NLStepBuffers* const memory = result->getStepBuffers();
    memory->clear();

    result->getState()->buildLists(memory->listBuffer(), result->getResult()->getRaw());
}

void NLExecutor::runOptionalReset(NLExecutionContext* context, NLFunctionData* data) {
    NLOptionalResetData* reset = static_cast<NLOptionalResetData*>(data);
    NLOptionalState* state = reset->getState();

    state->reset();
    extendRowTag(reset->getTag(), state->getRowCount());
}

void NLExecutor::runOptionalCollect(NLExecutionContext* context, NLFunctionData* data) {
    NLOptionalCollectData* collect = static_cast<NLOptionalCollectData*>(data);
    NLOptionalState* state = collect->getState();

    for (const NLSortCollectData::Append& append : collect->appends()) {
        appendCollectedChunk(append, collect->getState()->values());
    }

    const ColumnVector<uint64_t>* tag = collect->getTag();
    if (!tag) {
        // No input row to tag: the step is the single empty row, which this step's rows
        // match - and a predicate that cut them all leaves nothing to match it.
        const std::vector<NLSortCollectData::Append>& appends = collect->appends();
        bioassert(!appends.empty(), "nl.optional_collect needs at least one column");

        if (appends.front()._input->size() > 0) {
            state->markMatched(0);
        }

        return;
    }

    for (const uint64_t row : tag->getRaw()) {
        state->markMatched(row);
    }

    if (!state->isAnyOrder()) {
        state->appendTags(tag->getRaw());
    }
}

void NLExecutor::runOptionalDrainLoop(NLExecutionContext* context, NLFunctionData* data) {
    NLOptionalDrainLoopData* loopData = static_cast<NLOptionalDrainLoopData*>(data);
    NLOptionalState* state = loopData->getState();

    const NLStmtContainer* loopBody = loopData->getStmts();
    const size_t chunkSize = context->getChunkSize();

    const NLLimitState* limit = loopData->getLimit();

    const std::vector<NLOptionalDrainLoopData::DrainColumn>& columns = loopData->columns();
    const std::vector<size_t>& missedRaw = state->missedRows().getRaw();

    NLStepBudget budget(limit, chunkSize);

    if (state->isAnyOrder()) {
        const size_t matchedRows = state->getMatchedRowCount();
        for (size_t offset = 0; offset < matchedRows && !budget.isSpent();) {
            const size_t stepRows = std::min(budget.nextStepRows(), matchedRows - offset);

            for (const NLOptionalDrainLoopData::DrainColumn& column : columns) {
                column._copy(column._buffer, offset, stepRows, column._output);
            }

            runBody(context, loopBody);
            offset += stepRows;
        }

        const std::span<const size_t> missed {missedRaw};
        for (size_t offset = 0; offset < missed.size() && !budget.isSpent();) {
            const size_t stepRows = std::min(budget.nextStepRows(), missed.size() - offset);

            layOutMissedRows(columns, missed.subspan(offset, stepRows));

            runBody(context, loopBody);
            offset += stepRows;
        }

        return;
    }

    // One row per input row nothing matched joins the matched rows in the buffers. They view
    // the step's own chunks, which stand until the drain is over.
    if (!missedRaw.empty()) {
        layOutMissedRows(columns, missedRaw);

        for (const NLOptionalDrainLoopData::DrainColumn& column : columns) {
            column._append(column._output, column._buffer);
        }

        state->appendMissedTags();
    }

    // The buffered rows leave in the order of the input rows they answer for, re-chunked:
    // as they stand when that is their order, gathered otherwise
    const std::span<const size_t> rowsInInputOrder = state->rowsInInputOrder();
    const size_t totalRows = state->getMatchedRowCount();

    for (size_t offset = 0; offset < totalRows && !budget.isSpent();) {
        const size_t stepRows = std::min(budget.nextStepRows(), totalRows - offset);

        for (const NLOptionalDrainLoopData::DrainColumn& column : columns) {
            if (rowsInInputOrder.empty()) {
                column._copy(column._buffer, offset, stepRows, column._output);
            } else {
                column._gather(column._buffer, rowsInInputOrder.subspan(offset, stepRows), column._output);
            }
        }

        runBody(context, loopBody);
        offset += stepRows;
    }
}

void NLExecutor::runSubqueryExpressionReset(NLExecutionContext* context, NLFunctionData* data) {
    NLSubqueryExpressionResetData* reset = static_cast<NLSubqueryExpressionResetData*>(data);
    NLSubqueryExpressionState* state = reset->getState();

    state->reset();
    extendRowTag(reset->getTag(), state->getRowCount());
}

void NLExecutor::runExistsMark(NLExecutionContext* context, NLFunctionData* data) {
    NLExistsMarkData* mark = static_cast<NLExistsMarkData*>(data);
    NLExistsState* state = mark->getState();

    const ColumnVector<uint64_t>* tag = mark->getTag();
    if (!tag) {
        // Every row of this step answers for one input row, which they mark - and a
        // predicate that cut them all leaves nothing to mark it.
        const std::vector<const Column*>& columns = mark->columns();
        bioassert(!columns.empty(), "nl.exists_mark needs at least one column when it has no tag");

        if (columns.front()->size() > 0) {
            state->markMatched(untaggedRow(mark->getRow()));
        }

        return;
    }

    for (const uint64_t row : tag->getRaw()) {
        state->markMatched(row);
    }
}

void NLExecutor::runCountSubqueryTally(NLExecutionContext* context, NLFunctionData* data) {
    NLCountSubqueryTallyData* tally = static_cast<NLCountSubqueryTallyData*>(data);
    NLCountSubqueryState* state = tally->getState();

    const ColumnVector<uint64_t>* tag = tally->getTag();
    if (!tag) {
        const Column* rows = tally->getRows();
        state->addRows(untaggedRow(tally->getRow()), rows->size());

        return;
    }

    state->addTaggedRows(tag->getRaw());
}
