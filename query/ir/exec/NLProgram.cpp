#include "NLProgram.h"

#include <algorithm>
#include <array>
#include <iterator>
#include <limits>
#include <numeric>
#include <ranges>

#include "NLExecutionContext.h"
#include "NLRuntimeProperty.h"
#include "NLMergeWorkingSet.h"
#include "Procedure.h"
#include "ProcedureData.h"
#include "NumberOrder.h"
#include "list/ListWriteCursor.h"

#include "BioAssert.h"
#include "IRException.h"

using namespace db;

namespace {

// The aggregates take turns folding a batch of rows, so the blocks a batch reaches stay in
// the L1 cache from one aggregate to the next
constexpr size_t FOLD_BATCH_ROWS = 256;

size_t alignOffset(size_t offset, size_t alignment) {
    return (offset + alignment - 1) / alignment * alignment;
}

template <Number Target>
bool convertNumber(const NLScanByPropertyValueLoopData::Literal& given, NLScanByPropertyValueLoopData::Literal& converted) {
    Target number {};

    bool converts = false;
    if (const int64_t* integer = std::get_if<int64_t>(&given)) {
        converts = convertNumberExactly(*integer, number);
    } else if (const double* floating = std::get_if<double>(&given)) {
        converts = convertNumberExactly(*floating, number);
    }

    if (converts) {
        converted = number;
    }

    return converts;
}

}

NLProgram::NLProgram() {
}

NLProgram::~NLProgram() {
}

void NLProgram::setColumnNames(std::span<const std::string_view> names) {
    _columnNames.assign(names.begin(), names.end());
}

void NLProgram::setOutputData(NLOutputData* outputData) {
    if (!_outputData) {
        _outputData = outputData;
        return;
    }

    // The first output's columns are the schema the sink is handed, so a later one writing
    // a column of another type would stream rows the declared header does not describe
    const NLOutputData::OutputColumns& declared = _outputData->outputs();
    const NLOutputData::OutputColumns& emitted = outputData->outputs();
    bioassert(declared.size() == emitted.size(), "Every output of a program declares the same columns");

    for (size_t index = 0; index < declared.size(); index++) {
        const Column* const declaredColumn = declared[index];
        const Column* const emittedColumn = emitted[index];

        const bool sameContainer = declaredColumn->getContainerKind() == emittedColumn->getContainerKind();
        const bool sameInternal = declaredColumn->getInternalKind() == emittedColumn->getInternalKind();

        bioassert(sameContainer && sameInternal, "Every output of a program declares the same column types");
    }
}

NLMergeNodeIndex* NLProgram::findMergeNodeIndex(const std::string& signature) const {
    const auto findIt = _mergeNodeIndexes.find(signature);
    if (findIt == end(_mergeNodeIndexes)) {
        return nullptr;
    }

    return findIt->second.get();
}

NLMergeNodeIndex* NLProgram::addMergeNodeIndex(const std::string& signature,
                                               const LabelSet& labels,
                                               const LabelSet& writeLabels,
                                               bool matchable,
                                               ColumnNodeIDs* scanNodes) {
    auto index = std::make_unique<NLMergeNodeIndex>(labels, writeLabels, matchable, scanNodes);
    NLMergeNodeIndex* indexPtr = index.get();
    _mergeNodeIndexes.emplace(signature, std::move(index));

    return indexPtr;
}

Column* db::allocOptValueColumn(LocalMemory* memory, ValueType valueType, size_t reserveSize) {
    Column* column = nullptr;
    const auto allocate = [&]<SupportedType T>() {
        ColumnOptVector<typename T::Primitive>* typed = memory->alloc<ColumnOptVector<typename T::Primitive>>();
        typed->reserve(reserveSize);
        column = typed;
    };
    ValueTypeDispatcher(valueType).execute(allocate);

    return column;
}

NLChunkKind db::chunkKindFromValueType(ValueType valueType) {
    switch (valueType) {
        case ValueType::Int64:
            return NLChunkKind::Int64;
        break;

        case ValueType::UInt64:
            return NLChunkKind::UInt64;
        break;

        case ValueType::Double:
            return NLChunkKind::Double;
        break;

        case ValueType::String:
            return NLChunkKind::String;
        break;

        case ValueType::Bool:
            return NLChunkKind::Bool;
        break;

        case ValueType::Embedding:
            return NLChunkKind::Embedding;
        break;

        case ValueType::List:
            return NLChunkKind::List;
        break;

        case ValueType::DateTime:
            return NLChunkKind::DateTime;
        break;

        case ValueType::Map:
            return NLChunkKind::Map;
        break;

        case ValueType::Duration:
            return NLChunkKind::Duration;
        break;

        case ValueType::Point:
            return NLChunkKind::Point;
        break;

        case ValueType::Invalid:
        case ValueType::_SIZE:
            throw IRException("No column is laid out for an invalid value type");
        break;
    }

    bioassert(false, "Unknown ValueType");
    return NLChunkKind::Int64;
}

NLRuntimeProperty* NLProgram::getRuntimeProperty(std::string_view name) {
    std::unique_ptr<NLRuntimeProperty>& property = _runtimeProperties[std::string(name)];
    if (!property) {
        property = std::make_unique<NLRuntimeProperty>(name);
    }

    return property.get();
}

void NLScanByPropertyValueLoopData::setBoundValue(const Column* boundValue, ValueType boundType) {
    _boundValue = boundValue;
    _boundType = boundType;
}

bool NLScanByPropertyValueLoopData::convertToStored(ValueType stored, const Literal& given, Literal& converted) {
    if (stored == ValueType::Int64) {
        return convertNumber<types::Int64::Primitive>(given, converted);
    } else if (stored == ValueType::UInt64) {
        return convertNumber<types::UInt64::Primitive>(given, converted);
    } else if (stored == ValueType::Double) {
        return convertNumber<types::Double::Primitive>(given, converted);
    } else if (stored == ValueType::Bool && std::holds_alternative<CustomBool>(given)) {
        converted = given;
        return true;
    } else if (stored == ValueType::String && std::holds_alternative<std::string>(given)) {
        converted = given;
        return true;
    }

    return false;
}

NLProcedureState::NLProcedureState(const Procedure* procedure,
                                   ProcedureData* data,
                                   const ProcedureContext* context)
    : _procedure(procedure),
    _data(data),
    _context(*context)
{
    _context.setListBuffer(&_stepBuffers.listBuffer());
    _context.setStringBuffer(&_stepBuffers.stringBuffer());

    _procedureState.setData(data);
    _procedureState.setContext(&_context);
}

NLProcedureState::~NLProcedureState() {
    const Procedure::DeallocCallback dealloc = _procedure->getDeallocCallback();
    if (dealloc) {
        dealloc(_data);
    }
}

NLShortestPathState::~NLShortestPathState() {
}

NLExploreStep::NLExploreStep(PathExplorationDir direction,
                             bool filtersByType,
                             std::span<const EdgeTypeID> edgeTypes,
                             bool matchable)
    : _direction(direction),
    _filtersByType(filtersByType),
    _edgeTypes(edgeTypes.begin(), edgeTypes.end()),
    _matchable(matchable)
{
}

NLExploreStep::~NLExploreStep() {
}

bool NLVectorSearchLoopData::hasSearched(std::string_view indexName,
                                         size_t neighbourCount,
                                         std::span<const float> queryVector) const {
    return _searched
        && _searchedIndexName == indexName
        && _searchedNeighbourCount == neighbourCount
        && std::ranges::equal(_searchedVector, queryVector);
}

void NLVectorSearchLoopData::markSearched(std::string_view indexName,
                                          size_t neighbourCount,
                                          std::span<const float> queryVector) {
    _searchedIndexName = indexName;
    _searchedNeighbourCount = neighbourCount;
    _searchedVector.assign(queryVector.begin(), queryVector.end());
    _searched = true;
}

NLExploreStep* NLExplorePathsLoopData::addStep(PathExplorationDir direction,
                                               bool filtersByType,
                                               std::span<const EdgeTypeID> edgeTypes,
                                               bool matchable) {
    _steps.push_back(std::make_unique<NLExploreStep>(direction, filtersByType, edgeTypes, matchable));

    return _steps.back().get();
}

bool NLCaseData::scattersItsRows() const {
    const auto scatters = [](const Branch& branch) { return branch._write._scatter != nullptr; };
    const bool defaultScatters = !_defaultValue || _writeDefault._scatter;

    return _resetValid && defaultScatters && std::ranges::all_of(_branches, scatters);
}

bool NLExplorePathsLoopData::isMatchable() const {
    return std::ranges::all_of(_steps, [](const std::unique_ptr<NLExploreStep>& step) {
        return step->isMatchable();
    });
}

NLNodeSetState::NLNodeSetState() {
}

NLNodeSetState::~NLNodeSetState() {
}

void NLNodeSetState::reset() {
    _nodes.clear();
    _ordered = false;
}

void NLNodeSetState::add(std::span<const NodeID> nodes) {
    _nodes.insert(_nodes.end(), nodes.begin(), nodes.end());
    _ordered = false;
}

std::span<const NodeID> NLNodeSetState::getNodes() {
    if (!_ordered) {
        std::sort(_nodes.begin(), _nodes.end());
        _nodes.erase(std::unique(_nodes.begin(), _nodes.end()), _nodes.end());
        _ordered = true;
    }

    return _nodes;
}

void NLProcedureState::setExecutionContext(const NLExecutionContext* context) {
    _context.setWriteBuffer(context->getWriteBuffer());
}

void NLProcedureState::prepareOrResetForNewDrive() {
    // A procedure reads its argument columns in its prepare step - gnn.neighbourhoodSample
    // builds its sampling iterator over the input nodes there - so the call is prepared
    // on its first drive, once the producing loop has filled them, rather than when its
    // handle is bound.
    if (!_prepared) {
        prepare();
        return;
    }

    // Preparing the call already left the procedure at its first row, so the drive that
    // prepared it needs no rewind - and a procedure whose rows cannot be re-read would
    // refuse one it never needed.
    if (!_driven) {
        return;
    }

    reset();
}

void NLProcedureState::prepare() {
    _procedureState.setStep(ProcedureState::Step::PREPARE);
    _procedureState.clearFinished();
    _procedure->getExecCallback()(&_procedureState);

    if (_procedureState.isFinished()) {
        throw IRException("A procedure cannot finish in its prepare step");
    }

    _prepared = true;
    _driven = false;
}

void NLProcedureState::reset() {
    _procedureState.setStep(ProcedureState::Step::RESET);
    _procedureState.clearFinished();
    _procedure->getExecCallback()(&_procedureState);

    if (_procedureState.isFinished()) {
        throw IRException("A procedure cannot finish in its reset step");
    }

    _driven = false;
}

void NLProcedureState::execute() {
    _stepBuffers.clear();

    _procedureState.setStep(ProcedureState::Step::EXECUTE);
    _procedureState.clearFinished();
    _procedure->getExecCallback()(&_procedureState);

    _driven = true;
}

size_t NLProcedureState::getRowCount() const {
    if (_resultColumns.empty()) {
        return 0;
    }

    return _resultColumns.front()->size();
}

size_t NLProcedureState::getInputRowCount() const {
    // A constant argument holds a single value however many rows the chunk has, so
    // only a row-aligned argument can size the input the procedure was handed; a
    // call passing constants alone hands it no rows a carry set could align with.
    const size_t argumentCount = _procedure->argumentTypes().size();

    for (size_t argumentIndex = 0; argumentIndex < argumentCount; argumentIndex++) {
        const Column* argument = _data->getInputColumn(argumentIndex);
        if (!argument) {
            continue;
        }

        if (argument->getContainerKind() != ContainerKind::code<ColumnConst>()) {
            return argument->size();
        }
    }

    return 0;
}

size_t NLOptionalState::getRowCount() const {
    if (_inputColumns.empty()) {
        return 1;
    }

    return _inputColumns.front()->size();
}

size_t NLOptionalState::getMatchedRowCount() const {
    if (_buffers.empty()) {
        return 0;
    }

    return _buffers.front()->size();
}

void NLOptionalState::reset() {
    for (Column* buffer : _buffers) {
        buffer->clear();
    }

    _values.clear();
    _tagOrder.clear();
    _matched.assign(getRowCount(), false);

    _missedRows.clear();
    _swept = false;
}

void NLOptionalState::release() {
    for (Column* buffer : _buffers) {
        buffer->clear();
    }

    _values.release();
    _tagOrder.release();

    _matched.clear();
    _matched.shrink_to_fit();

    ChunkVector<size_t>& missedRows = _missedRows.getRaw();
    missedRows.clear();
    missedRows.shrink_to_fit();
    _swept = false;

    _missedTags.clear();
    _missedTags.shrink_to_fit();
}

bool NLOptionalState::holdsChunks() const {
    const bool rowsHoldChunks = _matched.capacity() != 0 || _missedRows.getRaw().capacity() != 0 || _missedTags.capacity() != 0;

    return _values.getValueCount() != 0 || _tagOrder.holdsChunks() || rowsHoldChunks;
}

const ColumnVector<size_t>& NLOptionalState::missedRows() {
    if (_swept) {
        return _missedRows;
    }

    ChunkVector<size_t>& missedRaw = _missedRows.getRaw();
    missedRaw.resize(std::ranges::count(_matched, false));

    const auto isMissed = [this](size_t row) { return !_matched[row]; };
    std::ranges::copy_if(std::views::iota(size_t {0}, _matched.size()), missedRaw.begin(), isMissed);

    _swept = true;

    return _missedRows;
}

void NLOptionalState::appendMissedTags() {
    const ChunkVector<size_t>& missed = missedRows().getRaw();
    _missedTags.assign(missed.begin(), missed.end());
    _tagOrder.append(_missedTags);
}

std::span<const size_t> NLOptionalState::rowsInInputOrder() {
    // A step that is the single empty row tags nothing: its rows all answer for that row
    if (_tagOrder.getRowCount() == 0) {
        return {};
    }

    bioassert(_tagOrder.getRowCount() == getMatchedRowCount(), "An OPTIONAL MATCH holds one tag per row it buffers");

    return _tagOrder.rowsByTag();
}

NLSubqueryExpressionState::~NLSubqueryExpressionState() {
}

size_t NLSubqueryExpressionState::getRowCount() const {
    if (_inputColumns.empty()) {
        return 1;
    }

    return _inputColumns.front()->size();
}

void NLExistsState::reset() {
    _answers->getRaw().assign(getRowCount(), CustomBool {false});
}

void NLCountSubqueryState::reset() {
    _counts->getRaw().assign(getRowCount(), 0);
}

void NLCountSubqueryState::addRows(uint64_t row, size_t rowCount) {
    ChunkVector<uint64_t>& counts = _counts->getRaw();
    bioassert(row < counts.size(), "Row {} is outside the {} rows of the step", row, counts.size());
    counts[row] += rowCount;
}

void NLCountSubqueryState::addTaggedRows(std::span<const uint64_t> tag) {
    ChunkVector<uint64_t>& counts = _counts->getRaw();

    for (const uint64_t row : tag) {
        bioassert(row < counts.size(), "Row tag {} is outside the {} rows of the step", row, counts.size());
        counts[row]++;
    }
}

NLSubqueryExpressionResetData::NLSubqueryExpressionResetData(NLSubqueryExpressionState* state, ColumnVector<uint64_t>* tag)
    : _state(state),
    _tag(tag)
{
}

NLCountSubqueryTallyData::NLCountSubqueryTallyData(NLCountSubqueryState* state,
                                                   const ColumnVector<uint64_t>* tag,
                                                   const ColumnVector<uint64_t>* row,
                                                   const Column* rows)
    : _state(state),
    _tag(tag),
    _row(row),
    _rows(rows)
{
}

void NLRowListsState::reset(size_t rowCount) {
    _rowCount = rowCount;
    _cells.clear();
    _rows.clear();
    _stagedValues.clear();
}

void NLListComprehensionData::release() {
    _stagedElements.clear();
    _stagedElements.shrink_to_fit();
    _stagedValues.release();
    _stagedCounts.clear();
    _stagedCounts.shrink_to_fit();
}

void NLRowListsState::release() {
    reset(0);
    _stagedValues.release();

    _cells.shrink_to_fit();
    _rows.shrink_to_fit();

    _ordered.clear();
    _ordered.shrink_to_fit();
    _starts.clear();
    _starts.shrink_to_fit();
    _next.clear();
    _next.shrink_to_fit();
}

void NLRowListsState::stage(size_t row, ListBuffer<>::ListItemVariant& value) {
    bioassert(row < _rowCount, "Row tag {} is outside the {} rows of the step", row, _rowCount);

    _cells.push_back(_stagedValues.ownCell(value));
    _rows.push_back(row);
}

void NLRowListsState::buildLists(ListBuffer<>& listBuffer, ChunkVector<ListView>& lists) {
    _starts.assign(_rowCount + 1, 0);

    for (const size_t row : _rows) {
        _starts[row + 1]++;
    }

    for (size_t row = 0; row < _rowCount; row++) {
        _starts[row + 1] += _starts[row];
    }

    // The cells under the row they belong to: each row's run of them is the list it gets
    const size_t cellCount = _cells.size();
    _ordered.resize(cellCount);

    _next.assign(_starts.begin(), _starts.end() - 1);

    for (size_t cellIndex = 0; cellIndex < cellCount; cellIndex++) {
        const size_t row = _rows[cellIndex];

        _ordered[_next[row]] = _cells[cellIndex];
        _next[row]++;
    }

    ListWriteCursor cursor = listBuffer.reserveViews(cellCount);
    for (const CellView cell : _ordered) {
        cursor.writeView(cell);
    }

    const ListView region = cursor.getView();
    lists.resize(_rowCount);

    for (size_t row = 0; row < _rowCount; row++) {
        lists[row] = region.slice(_starts[row], _starts[row + 1] - _starts[row]);
    }
}

void NLSortState::reset() {
    for (Column* buffer : _buffers) {
        buffer->clear();
    }

    _values.clear();
    _permutation.clear();
    _sorted = false;
}

void NLSortState::release() {
    reset();
    _values.release();
    _permutation.getRaw().shrink_to_fit();

    _appendedRows.clear();
    _appendedRows.shrink_to_fit();

    ChunkVector<size_t>& keptIndices = _keptIndices.getRaw();
    keptIndices.clear();
    keptIndices.shrink_to_fit();
}

size_t NLRowState::getRowCount() const {
    if (_buffers.empty()) {
        return 0;
    }

    return _buffers.front()->size();
}

std::span<const size_t> NLRowState::rowsByTag() {
    bioassert(_tagOrder.getRowCount() == getRowCount(), "A row accumulator holds one tag per row, or none");

    return _tagOrder.rowsByTag();
}

void NLRowState::reset() {
    for (Column* buffer : _buffers) {
        buffer->clear();
    }

    _values.clear();
    _tagOrder.clear();
}

void NLRowState::release() {
    reset();
    _values.release();
    _tagOrder.release();
}

NLDependentResetData::NLDependentResetData(NLDependentBuffer* buffer)
    : _buffer(buffer)
{
}

NLDependentResetData::~NLDependentResetData() {
}

NLDependentEnterData::NLDependentEnterData(NLDependentBuffer* buffer, ColumnVector<uint64_t>* slots)
    : _buffer(buffer),
    _slots(slots)
{
}

NLDependentEnterData::~NLDependentEnterData() {
}

void NLDependentEnterData::addKey(const NLCarriedColumn& key) {
    _keyColumns.push_back(key.getInput());
    _newKeys.push_back(key);
}

NLDependentCollectData::NLDependentCollectData(NLDependentBuffer* buffer)
    : _buffer(buffer)
{
}

NLDependentCollectData::~NLDependentCollectData() {
}

NLDependentKeptData::NLDependentKeptData(const NLDependentBuffer* buffer)
    : _buffer(buffer)
{
}

NLDependentKeptData::~NLDependentKeptData() {
}

NLDependentProbeLoopData::NLDependentProbeLoopData(NLDependentBuffer* buffer, const ColumnVector<uint64_t>* slots)
    : _buffer(buffer),
    _slots(slots),
    _writer(buffer)
{
}

NLDependentProbeLoopData::~NLDependentProbeLoopData() {
}

NLDependentCondition* NLDependentProbeLoopData::makeCondition() {
    _condition = std::make_unique<NLDependentCondition>(_buffer);
    _writer.setCondition(_condition.get());

    return _condition.get();
}

void NLHashJoinState::reset() {
    for (Column* buffer : _buffers) {
        buffer->clear();
    }

    _values.clear();
    _index.clear();
}

void NLHashJoinState::release() {
    reset();
    _values.release();
    _index.release();
}

bool NLHashJoinState::holdsChunks() const {
    return _values.getValueCount() != 0 || _index.holdsChunks();
}

NLAggregateState::NLAggregateState() {
}

NLAggregateState::~NLAggregateState() {
}

void NLAggregateState::setStateType(const NLGroupAggregateStateType& stateType) {
    _stateType = stateType;
    _place.resize(stateType._size);
}

void NLAggregateState::reset() {
    _stateType._init(NLGroupStatePlaces(_place.data(), _stateType._size), 0, 1);
    _values.clear();
}

void NLAggregateState::emit(Column* output, NLStepBuffers* stepBuffers) {
    _stateType._emit(NLGroupStatePlaces(_place.data(), _stateType._size), 0, 1, output, stepBuffers);
}

NLGroupDistinctTally::NLGroupDistinctTally() {
}

NLGroupDistinctTally::~NLGroupDistinctTally() {
}

// A value of up to 8 bytes is keyed beside its group in one table. Any other is numbered first,
// and its number keyed beside the group.
void NLGroupDistinctTally::setValueKey(const NLGroupHashKey& valueKey) {
    _keysPairs = valueKey._shape == NLGroupKeyShape::Fixed && valueKey._packing._width <= sizeof(uint64_t);

    NLGroupHashKey rowGroupKey;

    if (_keysPairs) {
        NLGroupHashTable::buildNarrowRowGroupKey(rowGroupKey);

        _pairs.addKey(rowGroupKey);
        _pairs.addKey(valueKey);
        _pairs.chooseTable();
        return;
    }

    _values.addKey(valueKey);
    _values.chooseTable();

    NLGroupHashTable::buildRowGroupKey(rowGroupKey);

    _pairs.addKey(rowGroupKey);
    _pairs.addKey(rowGroupKey);
    _pairs.chooseTable();
}

void NLGroupDistinctTally::assign(const Column* rowGroups, const Column* values) {
    const size_t rowCount = rowGroups->size();

    if (_keysPairs) {
        const std::array<const Column*, 2> pairColumns {rowGroups, values};
        _pairs.assign(pairColumns, rowCount);
    } else {
        const std::array<const Column*, 1> valueColumns {values};
        _values.assign(valueColumns, rowCount);

        const std::array<const Column*, 2> pairColumns {rowGroups, _values.getRowGroupColumn()};
        _pairs.assign(pairColumns, rowCount);
    }

    _newRows.assign(rowCount, 0);
    for (const size_t row : _pairs.getNewGroupRows()) {
        _newRows[row] = 1;
    }
}

void NLGroupDistinctTally::clear() {
    _values.clear();
    _pairs.clear();
}

void NLGroupDistinctTally::release() {
    _values.release();
    _pairs.release();

    _newRows.clear();
    _newRows.shrink_to_fit();
}

NLGroupTable::NLGroupTable() {
}

NLGroupTable::~NLGroupTable() {
}

void NLGroupTable::addKeyColumn(const NLGroupHashKey& hashKey, const KeyColumn& key) {
    _hashTable.addKey(hashKey);
    _keyColumns.push_back(key);
    _keyInputs.push_back(key._input);
    _numberGroups.emplace_back();
}

void NLGroupTable::bindKeyInput(size_t keyIndex, const Column* input) {
    _keyColumns[keyIndex]._input = input;
    _keyInputs[keyIndex] = input;
}

void NLGroupTable::assign(size_t rowCount) {
    _hashTable.assign(_keyInputs, rowCount);

    const ChunkVector<size_t>& newGroupRows = _hashTable.getNewGroupRows();
    const size_t keyCount = _keyColumns.size();
    const bool keepsKeyValues = _hashTable.keepsKeyValues();

    for (size_t keyIndex = 0; keyIndex < keyCount; keyIndex++) {
        const KeyColumn& key = _keyColumns[keyIndex];

        if (keepsKeyValues) {
            _hashTable.appendCreatedKeyValues(key._buffer);
        } else {
            findHeldGroups(keyIndex);
            key._gatherAppend(key._input, newGroupRows, _heldGroups, key._buffer, _keyValues);
        }
    }
}

// A number first comes with a value no earlier row held, which creates a group: a group that
// comes later with the number takes that group's copy of the value when it keys the same one
void NLGroupTable::findHeldGroups(size_t keyIndex) {
    _heldGroups.clear();

    const NLNumberedKey* numberedKey = _hashTable.getNumberedKey(keyIndex);
    if (!numberedKey) {
        return;
    }

    const ChunkVector<size_t>& newGroupRows = _hashTable.getNewGroupRows();
    std::vector<size_t>& numberGroups = _numberGroups[keyIndex];
    size_t group = _hashTable.getGroupCount() - newGroupRows.size();

    for (const size_t row : newGroupRows) {
        const uint64_t number = numberedKey->getNumber(row);

        if (number < numberGroups.size()) {
            _heldGroups.push_back(numberGroups[number]);
        } else {
            bioassert(number == numberGroups.size(), "A value takes the next number the first time it comes");
            numberGroups.push_back(group);
            _heldGroups.push_back(NLGroupAssignment::NO_GROUP);
        }

        group++;
    }
}

void NLGroupTable::emitKeys(size_t begin, size_t count) {
    for (const KeyColumn& key : _keyColumns) {
        key._emitCopy(key._buffer, begin, count, key._output);
    }
}

void NLGroupTable::gatherKeys(const ColumnVector<size_t>* groups) {
    for (const KeyColumn& key : _keyColumns) {
        key._gather(key._buffer, groups->getRaw(), key._output);
    }
}

void NLGroupTable::permuteGroups(std::span<const size_t> order) {
    for (const KeyColumn& key : _keyColumns) {
        key._gather(key._buffer, order, key._output);
        key._emitCopy(key._output, 0, order.size(), key._buffer);
    }
}

void NLGroupTable::clear() {
    _hashTable.clear();
    _keyValues.clear();

    for (std::vector<size_t>& numberGroups : _numberGroups) {
        numberGroups.clear();
    }

    for (const KeyColumn& key : _keyColumns) {
        key._buffer->clear();
    }
}

void NLGroupTable::release() {
    clear();
    _hashTable.release();
    _keyValues.release();

    for (std::vector<size_t>& numberGroups : _numberGroups) {
        numberGroups.shrink_to_fit();
    }

    _heldGroups.clear();
    _heldGroups.shrink_to_fit();
}

void NLGroupAggregates::add(const Aggregate& aggregate) {
    const NLGroupAggregateStateType& stateType = aggregate._stateType;

    bioassert(_groupCount == 0, "An aggregate is placed in the blocks before any group has one");

    const size_t offset = alignOffset(_statesEnd, stateType._alignment);

    _statesEnd = offset + stateType._size;
    _alignment = std::max(_alignment, stateType._alignment);
    _stride = alignOffset(_statesEnd, _alignment);

    _aggregates.push_back(aggregate);
    _aggregates.back()._stateOffset = offset;
}

void NLGroupAggregates::grow(size_t groupCount) {
    const size_t heldCount = _groupCount;
    if (groupCount <= heldCount) {
        return;
    }

    _blocks.resize(groupCount * _stride);
    _groupCount = groupCount;

    for (const Aggregate& aggregate : _aggregates) {
        aggregate._stateType._init(getPlaces(aggregate), heldCount, groupCount - heldCount);
    }
}

void NLGroupAggregates::fold(const ColumnVector<size_t>* rowGroups) {
    NLValueStore& values = _values.getActive();
    const ChunkVector<size_t>& groups = rowGroups->getRaw();
    const size_t rowCount = groups.size();

    for (const Aggregate& aggregate : _aggregates) {
        if (aggregate._distinct) {
            aggregate._distinct->assign(rowGroups, aggregate._input);
        }
    }

    for (size_t beginRow = 0; beginRow < rowCount; beginRow += FOLD_BATCH_ROWS) {
        const size_t endRow = std::min(rowCount, beginRow + FOLD_BATCH_ROWS);

        for (Aggregate& aggregate : _aggregates) {
            aggregate._fold(getPlaces(aggregate),
                            aggregate._input,
                            groups,
                            beginRow,
                            endRow,
                            aggregate._distinct,
                            values);
        }
    }
}

void NLGroupAggregates::emit(size_t begin, size_t count, NLStepBuffers* stepBuffers) {
    for (const Aggregate& aggregate : _aggregates) {
        aggregate._stateType._emit(getPlaces(aggregate), begin, count, aggregate._output, stepBuffers);
    }
}

void NLGroupAggregates::permuteGroups(std::span<const size_t> order) {
    bioassert(order.size() == _groupCount, "A permutation of the groups moves the block of every group");

    _permutedBlocks.resize(_blocks.size());
    for (size_t place = 0; place < order.size(); place++) {
        const auto block = _blocks.begin() + static_cast<ptrdiff_t>(order[place] * _stride);
        std::copy_n(block, _stride, _permutedBlocks.begin() + static_cast<ptrdiff_t>(place * _stride));
    }

    _blocks.swap(_permutedBlocks);
}

void NLGroupAggregates::compactValues() {
    size_t liveCount = 0;
    for (const Aggregate& aggregate : _aggregates) {
        if (aggregate._stateType._reown) {
            liveCount += _groupCount;
        }
    }

    if (!_values.needsCompaction(liveCount)) {
        return;
    }

    NLValueStore& spare = _values.getSpare();
    for (const Aggregate& aggregate : _aggregates) {
        const NLGroupAggregateReownFunction reown = aggregate._stateType._reown;
        if (reown) {
            reown(getPlaces(aggregate), _groupCount, spare);
        }
    }

    _values.flip();
}

void NLGroupAggregates::clear() {
    _blocks.clear();
    _groupCount = 0;
    _values.clear();

    for (Aggregate& aggregate : _aggregates) {
        if (aggregate._distinct) {
            aggregate._distinct->clear();
        }
    }
}

void NLGroupAggregates::release() {
    clear();

    _blocks.shrink_to_fit();
    _permutedBlocks.clear();
    _permutedBlocks.shrink_to_fit();
    _values.release();

    for (Aggregate& aggregate : _aggregates) {
        if (aggregate._distinct) {
            aggregate._distinct->release();
        }
    }
}

NLGroupStatePlaces NLGroupAggregates::getPlaces(const Aggregate& aggregate) {
    return NLGroupStatePlaces(_blocks.data() + aggregate._stateOffset, _stride);
}

void NLGroupAggregateState::bindInputs(std::span<const Column* const> inputs) {
    const std::span<NLGroupAggregates::Aggregate> aggregates = _aggregates.getAggregates();
    const size_t keyCount = _groupTable.keyColumns().size();

    for (size_t keyIndex = 0; keyIndex < keyCount; keyIndex++) {
        _groupTable.bindKeyInput(keyIndex, inputs[keyIndex]);
    }

    for (size_t aggregateIndex = 0; aggregateIndex < aggregates.size(); aggregateIndex++) {
        aggregates[aggregateIndex]._input = inputs[keyCount + aggregateIndex];
    }
}

void NLGroupAggregateState::reset() {
    _groupTable.clear();
    _aggregates.clear();
}

void NLGroupAggregateState::release() {
    _groupTable.release();
    _aggregates.release();
    _emissionOrder.release();
}

void NLGroupAggregateState::clearRowTags() {
    _emissionOrder.clear();
}

void NLGroupAggregateState::noteRowTags(const ColumnVector<uint64_t>* rowTags) {
    const ChunkVector<uint64_t>& tags = rowTags->getRaw();
    if (tags.empty()) {
        return;
    }

    const std::span<const size_t> rowGroups = _groupTable.getRowGroups();
    bioassert(rowGroups.size() == tags.size(), "A sink fed by row tag takes one tag per row");

    _emissionOrder.noteRows(rowGroups, tags.data(), _groupTable.getGroupCount());
}

void NLGroupAggregateState::restoreStepOrder() {
    _emissionOrder.endStep(_groupTable.getGroupCount());
}

void NLGroupAggregateState::applyEmissionOrder() {
    const size_t groupCount = _groupTable.getGroupCount();
    _emissionOrder.endStep(groupCount);

    if (_emissionOrder.reorders()) {
        const ChunkVector<size_t>& order = _emissionOrder.getOrder();
        _groupTable.permuteGroups(order);
        _aggregates.grow(groupCount);
        _aggregates.permuteGroups(order);
    }

    _emissionOrder.settle();
}

NLGroupEmissionOrder::NLGroupEmissionOrder() {
}

NLGroupEmissionOrder::~NLGroupEmissionOrder() {
}

void NLGroupEmissionOrder::noteRows(std::span<const size_t> rowGroups, const uint64_t* rowTags, size_t groupCount) {
    bioassert(!_settled, "A sink fed by row tag takes no row once its groups were moved for its drain");

    _firstTags.resize(groupCount - _stepStart, std::numeric_limits<uint64_t>::max());

    for (size_t row = 0; row < rowGroups.size(); row++) {
        const size_t group = rowGroups[row];
        if (group >= _stepStart) {
            uint64_t& firstTag = _firstTags[group - _stepStart];
            firstTag = std::min(firstTag, rowTags[row]);
        }
    }
}

void NLGroupEmissionOrder::endStep(size_t groupCount) {
    _firstTags.resize(groupCount - _stepStart, std::numeric_limits<uint64_t>::max());
    _order.resize(groupCount);

    const std::span<size_t> stepOrder = std::span {_order}.subspan(_stepStart);
    std::iota(stepOrder.begin(), stepOrder.end(), _stepStart);

    const size_t stepStart = _stepStart;
    const ChunkVector<uint64_t>& firstTags = _firstTags;
    std::ranges::stable_sort(stepOrder, {}, [stepStart, &firstTags](size_t group) { return firstTags[group - stepStart]; });

    _reorders = _reorders || !std::ranges::is_sorted(stepOrder);
    _firstTags.clear();
    _stepStart = groupCount;
}

void NLGroupEmissionOrder::invert(ChunkVector<size_t>& places) const {
    places.resize(_order.size());
    for (size_t place = 0; place < _order.size(); place++) {
        places[_order[place]] = place;
    }
}

void NLGroupEmissionOrder::settle() {
    std::iota(_order.begin(), _order.end(), 0);
    _reorders = false;
    _settled = true;
}

void NLGroupEmissionOrder::clear() {
    _order.clear();
    _firstTags.clear();
    _stepStart = 0;
    _reorders = false;
    _settled = false;
}

void NLGroupEmissionOrder::release() {
    clear();
    _order.shrink_to_fit();
    _firstTags.shrink_to_fit();
}

NLCollectedGroups::NLCollectedGroups() {
}

NLCollectedGroups::~NLCollectedGroups() {
}

void NLCollectedGroups::addValues(std::span<const size_t> groups) {
    if (!_keyless) {
        _valueGroups.insert(_valueGroups.end(), groups.begin(), groups.end());
    }
    _sorted = false;
}

void NLCollectedGroups::sort(size_t groupCount, size_t valueCount) {
    const bool holdsTheseGroups = _keyless || _groupStarts.size() == groupCount + 1;
    if (_sorted && holdsTheseGroups) {
        return;
    }

    _sorted = true;
    _valueCount = valueCount;

    if (_keyless) {
        return;
    }

    _groupStarts.assign(groupCount + 1, 0);
    for (const size_t group : _valueGroups) {
        _groupStarts[group]++;
    }

    std::exclusive_scan(_groupStarts.begin(), _groupStarts.end(), _groupStarts.begin(), size_t {0});

    // A group's start is its cursor while its positions are placed, so it ends at the next
    // group's start; shifting the starts right puts them back
    _positions.resize(_valueGroups.size());
    if (_takesRowTags) {
        for (size_t entry = 0; entry < _valueGroups.size(); entry++) {
            _positions[_groupStarts[_valueGroups[entry]]++] = _orderedPositions[entry];
        }
    } else {
        for (size_t position = 0; position < _valueGroups.size(); position++) {
            _positions[_groupStarts[_valueGroups[position]]++] = position;
        }
    }

    std::shift_right(_groupStarts.begin(), _groupStarts.end(), 1);
    _groupStarts[0] = 0;
}

void NLCollectedGroups::copyPositions(size_t group, size_t firstIndex, size_t count, size_t* output) const {
    if (_keyless) {
        std::iota(output, output + count, firstIndex);
    } else {
        std::copy_n(_positions.begin() + _groupStarts[group] + firstIndex, count, output);
    }
}

void NLCollectedGroups::clear() {
    _valueGroups.clear();
    _groupStarts.clear();
    _positions.clear();
    _valueCount = 0;
    _sorted = false;
}

void NLCollectedGroups::release() {
    clear();
    clearRowTags();

    _valueGroups.shrink_to_fit();
    _groupStarts.shrink_to_fit();
    _positions.shrink_to_fit();
    _stepTags.shrink_to_fit();
    _orderedPositions.shrink_to_fit();

    _tagStarts.clear();
    _tagStarts.shrink_to_fit();
    _reorderedGroups.clear();
    _reorderedGroups.shrink_to_fit();
    _reorderedPositions.clear();
    _reorderedPositions.shrink_to_fit();
}

void NLCollectedGroups::clearRowTags() {
    _stepTags.clear();
    _orderedPositions.clear();
    _stepStart = 0;
}

void NLCollectedGroups::renumberGroups(std::span<const size_t> places) {
    for (size_t& group : _valueGroups) {
        group = places[group];
    }

    _sorted = false;
}

void NLCollectedGroups::setTakesRowTags(bool takesRowTags) {
    _takesRowTags = takesRowTags;
    if (takesRowTags) {
        _keyless = false;
    }
}

void NLCollectedGroups::addTaggedRows(std::span<const size_t> rowGroups, size_t first, size_t count) {
    const size_t entry = _valueGroups.size();

    _valueGroups.insert(_valueGroups.end(), rowGroups.begin() + first, rowGroups.begin() + first + count);
    _stepTags.insert(_stepTags.end(), _rowTags + first, _rowTags + first + count);

    _orderedPositions.resize(entry + count);
    std::iota(_orderedPositions.begin() + entry, _orderedPositions.end(), entry);

    _sorted = false;
}

// A stable counting sort of the step's entries by their tags, which run over the positions of
// the step's input rows
void NLCollectedGroups::restoreStepOrder() {
    const size_t stepEnd = _valueGroups.size();
    const bool inTagOrder = std::ranges::is_sorted(_stepTags);

    if (!inTagOrder) {
        const uint64_t lastTag = *std::ranges::max_element(_stepTags);
        _tagStarts.assign(lastTag + 2, 0);
        for (const uint64_t tag : _stepTags) {
            _tagStarts[tag + 1]++;
        }

        std::inclusive_scan(_tagStarts.begin(), _tagStarts.end(), _tagStarts.begin());

        const size_t stepCount = stepEnd - _stepStart;
        _reorderedGroups.resize(stepCount);
        _reorderedPositions.resize(stepCount);

        for (size_t index = 0; index < stepCount; index++) {
            const size_t ordered = _tagStarts[_stepTags[index]]++;
            _reorderedGroups[ordered] = _valueGroups[_stepStart + index];
            _reorderedPositions[ordered] = _orderedPositions[_stepStart + index];
        }

        std::ranges::copy(_reorderedGroups, _valueGroups.begin() + _stepStart);
        std::ranges::copy(_reorderedPositions, _orderedPositions.begin() + _stepStart);
        _sorted = false;
    }

    _stepTags.clear();
    _stepStart = stepEnd;
}

void NLCollectState::clearRowTags() {
    for (ValueColumn& valueColumn : _valueColumns) {
        valueColumn._groups.clearRowTags();
    }

    _emissionOrder.clear();
}

void NLCollectState::noteRowTags(const ColumnVector<uint64_t>* rowTags) {
    const ChunkVector<uint64_t>& tags = rowTags->getRaw();
    if (tags.empty()) {
        return;
    }

    const std::span<const size_t> rowGroups = _groupTable.getRowGroups();
    bioassert(rowGroups.size() == tags.size(), "A sink fed by row tag takes one tag per row");

    _emissionOrder.noteRows(rowGroups, tags.data(), _groupTable.getGroupCount());
}

void NLCollectState::restoreStepOrder() {
    for (ValueColumn& valueColumn : _valueColumns) {
        valueColumn._groups.restoreStepOrder();
    }

    _emissionOrder.endStep(_groupTable.getGroupCount());
}

void NLCollectState::applyEmissionOrder() {
    const size_t groupCount = _groupTable.getGroupCount();
    _emissionOrder.endStep(groupCount);

    if (_emissionOrder.reorders()) {
        const ChunkVector<size_t>& order = _emissionOrder.getOrder();
        _groupTable.permuteGroups(order);
        _aggregates.grow(groupCount);
        _aggregates.permuteGroups(order);

        _emissionOrder.invert(_groupPlaces);
        for (ValueColumn& valueColumn : _valueColumns) {
            valueColumn._groups.renumberGroups(_groupPlaces);
        }
    }

    _emissionOrder.settle();
}

NLCollectState::ValueColumn& NLCollectState::unwoundColumn() {
    if (_valueColumns.size() != 1) {
        throw IRException("nl.unwind_collect must drain an accumulator holding a single collected column");
    }

    return _valueColumns.front();
}

void NLCollectState::bindInputs(std::span<const Column* const> inputs) {
    const std::span<NLGroupAggregates::Aggregate> aggregates = _aggregates.getAggregates();
    const size_t keyCount = _groupTable.keyColumns().size();
    const size_t valueCount = _valueColumns.size();

    for (size_t keyIndex = 0; keyIndex < keyCount; keyIndex++) {
        _groupTable.bindKeyInput(keyIndex, inputs[keyIndex]);
    }

    for (size_t valueIndex = 0; valueIndex < valueCount; valueIndex++) {
        _valueColumns[valueIndex]._input = inputs[keyCount + valueIndex];
    }

    for (size_t aggregateIndex = 0; aggregateIndex < aggregates.size(); aggregateIndex++) {
        aggregates[aggregateIndex]._input = inputs[keyCount + valueCount + aggregateIndex];
    }
}

void NLCollectState::reset() {
    _groupTable.clear();

    const size_t groupCount = _groupTable.getGroupCount();

    for (ValueColumn& value : _valueColumns) {
        if (value._buffer) {
            value._buffer->clear();
        }

        if (value._distinct) {
            value._distinct->clear();
        }
        value._groups.clear();
    }

    _collectedValues.clear();
    _aggregates.clear();
    _aggregates.grow(groupCount);
}

void NLCollectState::release() {
    _groupTable.release();

    for (ValueColumn& value : _valueColumns) {
        if (value._buffer) {
            value._buffer->clear();
        }

        if (value._distinct) {
            value._distinct->release();
        }

        value._groups.release();
    }

    _collectedValues.release();
    _aggregates.release();
    _emissionOrder.release();

    _groupPlaces.clear();
    _groupPlaces.shrink_to_fit();
}

bool NLSortState::rowLess(size_t leftRow, size_t rightRow) const {
    // The first key that breaks the tie decides, most significant first; its
    // direction flips the comparator's sign.
    for (const Key& key : _keys) {
        int comparison = key._compare(key._buffer, leftRow, rightRow);
        if (!key._ascending) {
            comparison = -comparison;
        }

        if (comparison != 0) {
            return comparison < 0;
        }
    }

    return false;
}

void NLSortState::trimIfNeeded(size_t firstNewRow) {
    if (!_bounded || _buffers.empty()) {
        return;
    }

    // Trim only once the buffers have grown well past the bound, so the cost is
    // amortized: the buffers hold at most ~2 * topK rows (plus the chunk just
    // appended) between trims, never the full input. Saturate the doubled bound so
    // a pathologically large topK (2 * topK overflowing size_t) never fires a trim
    // rather than wrapping to a small threshold.
    const size_t rowCount = _buffers.front()->size();
    const size_t maxSize = std::numeric_limits<size_t>::max();
    const size_t trimThreshold = _topK > maxSize / 2 ? maxSize : 2 * _topK;
    const bool trims = rowCount > trimThreshold;

    if (trims) {
        trimToTopK(rowCount);
    }

    ownAppendedRows(firstNewRow, trims);
}

// The rows this step appended hold views into the buffers of the step that built them: the
// ones still held are copied into the store before that step runs again
void NLSortState::ownAppendedRows(size_t firstNewRow, bool trimmed) {
    _appendedRows.clear();

    if (trimmed) {
        const ChunkVector<size_t>& kept = _keptIndices.getRaw();
        std::ranges::copy_if(std::views::iota(size_t {0}, kept.size()),
                             std::back_inserter(_appendedRows),
                             [&kept, firstNewRow](size_t position) { return kept[position] >= firstNewRow; });
    } else {
        _appendedRows.resize(getRowCount() - firstNewRow);
        std::iota(_appendedRows.begin(), _appendedRows.end(), firstNewRow);
    }

    for (size_t columnIndex = 0; columnIndex < _buffers.size(); columnIndex++) {
        if (const NLReownRowsFunction reownRows = _reownRows[columnIndex]) {
            reownRows(_buffers[columnIndex], _appendedRows, _values);
        }
    }
}

void NLSortState::trimToTopK(size_t rowCount) {
    // Select the best topK rows: nth_element partitions the index permutation so
    // its first topK entries are the smallest by the sort order (ties at the
    // boundary broken arbitrarily, as LIMIT allows), then we keep that prefix.
    ChunkVector<size_t>& kept = _keptIndices.getRaw();
    kept.resize(rowCount);
    std::iota(kept.begin(), kept.end(), size_t {0});

    if (_topK < rowCount) {
        const auto less = [this](size_t leftRow, size_t rightRow) { return rowLess(leftRow, rightRow); };
        std::nth_element(kept.begin(), kept.begin() + _topK, kept.end(), less);
        kept.resize(_topK);
    }

    // Compact every buffer to the kept rows: gather the survivors into the scratch
    // column, then swap the two. Each column is independent and reads its own
    // buffer before it is replaced, so the shared kept-index list stays valid.
    for (size_t columnIndex = 0; columnIndex < _buffers.size(); columnIndex++) {
        _gathers[columnIndex](_buffers[columnIndex], _keptIndices.getRaw(), _tempBuffers[columnIndex]);
        _swaps[columnIndex](_buffers[columnIndex], _tempBuffers[columnIndex]);
    }
}

void NLSortState::sort() {
    // The first emit step sorts; a later call (there is only one emit loop today)
    // finds the order already computed and returns.
    if (_sorted) {
        return;
    }

    // Every buffer is row-aligned, so any one gives the accumulated row count. For
    // a bounded accumulator this is at most ~2 * topK (the residual the last trim
    // left), not the full input.
    const size_t rowCount = _buffers.empty() ? 0 : _buffers.front()->size();

    ChunkVector<size_t>& permutation = _permutation.getRaw();
    permutation.resize(rowCount);
    std::iota(permutation.begin(), permutation.end(), size_t {0});

    // Order rows by the keys; stable_sort keeps rows that tie on every key in
    // their collected order, so the result is deterministic regardless of how the
    // producing loop chunked them.
    const auto less = [this](size_t leftRow, size_t rightRow) { return rowLess(leftRow, rightRow); };
    std::stable_sort(permutation.begin(), permutation.end(), less);

    // A bounded accumulator emits only its best topK rows: cap the permutation
    // after the sort, dropping the residual the amortized trim left in the buffer.
    if (_bounded && permutation.size() > _topK) {
        permutation.resize(_topK);
    }

    _sorted = true;
}

NLMergeNodeIndex::NLMergeNodeIndex(const LabelSet& labels,
                                   const LabelSet& writeLabels,
                                   bool matchable,
                                   ColumnNodeIDs* scanNodes)
    : _labels(labels),
    _writeLabels(writeLabels),
    _scanNodes(scanNodes),
    _matchable(matchable)
{
}

NLMergeNodeIndex::~NLMergeNodeIndex() {
}

std::span<const NLMergeRef> NLMergeNodeIndex::find(std::string_view key) const {
    const auto findIt = _byKey.find(key);
    if (findIt == end(_byKey)) {
        return {};
    }

    return findIt->second;
}

NLMergePendingEdges::NLMergePendingEdges() {
}

NLMergePendingEdges::~NLMergePendingEdges() {
}

void NLMergePendingEdges::add(const NLMergeRef& source, const NLMergeRef& target, EdgeTypeID edgeType, uint64_t offset) {
    _outgoing[source.asKey()].push_back({._other=target, ._edgeType=edgeType, ._offset=offset});
    _incoming[target.asKey()].push_back({._other=source, ._edgeType=edgeType, ._offset=offset});
}

std::span<const NLMergePendingEdges::Entry> NLMergePendingEdges::outOf(const NLMergeRef& node) const {
    return lookup(_outgoing, node);
}

std::span<const NLMergePendingEdges::Entry> NLMergePendingEdges::into(const NLMergeRef& node) const {
    return lookup(_incoming, node);
}

std::span<const NLMergePendingEdges::Entry> NLMergePendingEdges::lookup(
        const std::unordered_map<uint64_t, std::vector<Entry>>& edges,
        const NLMergeRef& node) {
    const auto findIt = edges.find(node.asKey());
    if (findIt == end(edges)) {
        return {};
    }

    return findIt->second;
}

NLMergeData::NLMergeData(NLMergePendingEdges* pendingEdges, ColumnVector<CustomBool>* created, LocalMemory* memory)
    : _pendingEdges(pendingEdges),
    _created(created),
    _memory(memory),
    _workingSet(std::make_unique<NLMergeWorkingSet>())
{
}

NLMergeData::~NLMergeData() {
}

NLMakeMapData::NLMakeMapData(Column* result, NLStepBuffers* stepBuffers)
    : _result(result),
    _stepBuffers(stepBuffers)
{
}

NLMakeMapData::~NLMakeMapData() {
}

void NLMakeMapData::addEntry(const Entry& entry) {
    _entries.push_back(entry);
}

NLKeylessValue::NLKeylessValue(CellTag tag)
    : _tag(tag)
{
}

NLNeitherPositionNorKey::NLNeitherPositionNorKey(CellTag tag)
    : _tag(tag)
{
}

NLContainerIndexData::NLContainerIndexData(const Column* base,
                                           NLContainerReadFunction baseRead,
                                           const Column* index,
                                           NLSubscriptReadFunction indexRead,
                                           Column* result,
                                           NLStepBuffers* stepBuffers)
    : _base(base),
    _baseRead(baseRead),
    _index(index),
    _indexRead(indexRead),
    _result(result),
    _stepBuffers(stepBuffers)
{
}

NLContainerIndexData::~NLContainerIndexData() {
}

NLMergeMapsData::NLMergeMapsData(Column* result, NLStepBuffers* stepBuffers)
    : _result(result),
    _stepBuffers(stepBuffers)
{
}

NLMergeMapsData::~NLMergeMapsData() {
}

void NLMergeMapsData::addOperand(const Operand& operand) {
    _operands.push_back(operand);
}

NLFillNullsData::NLFillNullsData(const Column* value,
                                 const ColumnVector<CustomBool>* nullRows,
                                 const Column* fill,
                                 Column* result,
                                 NLFillNullRowsFn fillNullRows)
    : _value(value),
    _nullRows(nullRows),
    _fill(fill),
    _result(result),
    _fillNullRows(fillNullRows)
{
}

NLFillNullsData::~NLFillNullsData() {
}
