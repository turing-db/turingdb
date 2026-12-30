#include "NLProgramRows.h"

using namespace db;

NLAllRowsLoopData::NLAllRowsLoopData(const Column* rows, NLLimitState* limit)
    : _rows(rows),
    _limit(limit)
{
}

NLLimitInitData::NLLimitInitData(NLLimitState* state, size_t count, const Column* boundCount)
    : _state(state),
    _count(count),
    _boundCount(boundCount)
{
}

NLLimitRemainingData::NLLimitRemainingData(NLLimitState* state, const NLLimitState* source)
    : _state(state),
    _source(source)
{
}

NLLimitUpdateData::NLLimitUpdateData(NLLimitState* state, const Column* rows)
    : _state(state),
    _rows(rows)
{
}

NLLimitTruncateData::NLLimitTruncateData(NLLimitState* state)
    : _state(state)
{
}

NLSkipInitData::NLSkipInitData(NLSkipState* state, size_t count, const Column* boundCount)
    : _state(state),
    _count(count),
    _boundCount(boundCount)
{
}

NLSkipUpdateData::NLSkipUpdateData(NLSkipState* state, const Column* rows)
    : _state(state),
    _rows(rows)
{
}

NLSkipTruncateData::NLSkipTruncateData(NLSkipState* state)
    : _state(state)
{
}

NLSortResetData::NLSortResetData(NLSortState* state, const Column* boundTopK)
    : _state(state),
    _boundTopK(boundTopK)
{
}

NLSortCollectData::NLSortCollectData(NLSortState* state)
    : _state(state)
{
}

NLSortLoopData::NLSortLoopData(NLSortState* state)
    : _state(state)
{
}

NLDistinctState::NLDistinctState() {
}

NLDistinctState::~NLDistinctState() {
}

bool NLDistinctState::insertNull() {
    const bool first = !_holdsNull;
    _holdsNull = true;

    return first;
}

void NLDistinctState::reset() {
    switch (_keying) {
        case NLDistinctKeying::HashTable:
            _hashTable.clear();
        break;
        case NLDistinctKeying::IDs:
            _ids.clear();
            _holdsNull = false;
        break;
    }
}

void NLDistinctState::release() {
    reset();
    _hashTable.release();
}

NLDistinctResetData::NLDistinctResetData(NLDistinctState* state)
    : _state(state)
{
}

NLDistinctFilterData::NLDistinctFilterData(NLDistinctState* state)
    : _state(state)
{
}

NLFilterData::NLFilterData(const Column* mask, NLMaskSurvivorFunction survivors)
    : _mask(mask),
    _survivors(survivors)
{
}

NLRowTagsData::NLRowTagsData(const Column* rows, ColumnVector<uint64_t>* tag)
    : _rows(rows),
    _tag(tag)
{
}

NLReleaseData::NLReleaseData()
{
}

NLReleaseData::~NLReleaseData() {
}

NLRowResetData::NLRowResetData(NLRowState* state)
    : _state(state)
{
}

NLRowCollectData::NLRowCollectData(NLRowState* state)
    : _state(state)
{
}

NLRowLoopData::NLRowLoopData(NLRowState* state)
    : _state(state)
{
}

NLLazyState::NLLazyState()
{
}

NLLazyState::~NLLazyState() {
}

void NLLazyState::reset() {
    _filled = false;
    _values.clear();
}

NLLazySlotData::NLLazySlotData(NLLazyState* state)
    : _state(state)
{
}

NLLazyValue::NLLazyValue(const Column* row, Column* constant, NLUnaryFn read, NLValueStore* store)
    : _row(row),
    _constant(constant),
    _read(read),
    _store(store)
{
}

NLIfData::NLIfData(const bool* condition)
    : _condition(condition)
{
}

NLIfData::~NLIfData() {
}

NLGatherData::NLGatherData(const ColumnVector<uint64_t>* positions)
    : _positions(positions)
{
}

NLSubroutineData::NLSubroutineData() {
}

NLSubroutineData::~NLSubroutineData() {
}

NLSubroutineData* const* NLSubroutineData::addSubroutineArgument() {
    return &_subroutineArguments.emplace_back(nullptr);
}

NLCallData::NLCallData(NLSubroutineData* const* subroutine)
    : _subroutine(subroutine)
{
}

NLCallData::~NLCallData() {
}

NLLazyFillData::NLLazyFillData(NLLazyState* state, const Column* rows)
    : _state(state),
    _rows(rows)
{
}

NLLazyFillData::~NLLazyFillData() {
}
