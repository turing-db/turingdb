#include "ChunkFreeRuns.h"

#include <algorithm>
#include <bit>
#include <iterator>
#include <utility>

#include "BioAssert.h"

using namespace db;

ChunkFreeRuns::ChunkFreeRuns() {
}

ChunkFreeRuns::~ChunkFreeRuns() {
}

void ChunkFreeRuns::insert(char* begin, ChunkFreeRun run) {
    char* const end = begin + run._bytes;
    const RunMap::iterator next = _runs.lower_bound(begin);
    const RunMap::iterator previous = next == _runs.begin() ? _runs.end() : std::prev(next);

    const bool hasPrevious = previous != _runs.end();
    const bool hasNext = next != _runs.end();
    char* const previousEnd = hasPrevious ? previous->first + previous->second._bytes : nullptr;
    const bool overlaps = (hasPrevious && previousEnd > begin) || (hasNext && next->first < end);
    bioassert(!overlaps, "ChunkFreeRuns::insert: the run overlaps a free run");

    char* mergedBegin = begin;
    if (hasPrevious && previousEnd == begin) {
        mergedBegin = previous->first;
        run._bytes += previous->second._bytes;
        run._freedMilliseconds = std::min(run._freedMilliseconds, previous->second._freedMilliseconds);
        remove(previous);
    }

    if (hasNext && next->first == end) {
        run._bytes += next->second._bytes;
        run._freedMilliseconds = std::min(run._freedMilliseconds, next->second._freedMilliseconds);
        remove(next);
    }

    add(mergedBegin, run);
}

bool ChunkFreeRuns::takeFirstFit(size_t bytes, char*& begin, ChunkFreeRun& run) {
    const size_t requestBin = getBin(bytes);
    const uint64_t requestBinMask = uint64_t {1} << requestBin;

    char* first = nullptr;
    if ((_filledBins & requestBinMask) != 0) {
        for (const auto& [runBegin, runBytes] : _bins[requestBin]) {
            if (runBytes >= bytes) {
                first = runBegin;
                break;
            }
        }
    }

    uint64_t largerBins = _filledBins & ~(requestBinMask | (requestBinMask - 1));
    while (largerBins != 0) {
        const size_t bin = static_cast<size_t>(std::countr_zero(largerBins));
        char* const binFirst = _bins[bin].begin()->first;
        if (!first || binFirst < first) {
            first = binFirst;
        }

        largerBins &= largerBins - 1;
    }

    if (!first) {
        return false;
    }

    const RunMap::iterator found = _runs.find(first);
    begin = first;
    run = found->second;
    remove(found);

    return true;
}

void ChunkFreeRuns::takeWithin(char* begin, char* end, std::vector<std::pair<char*, ChunkFreeRun>>& runs) {
    RunMap::iterator run = _runs.lower_bound(begin);
    while (run != _runs.end() && run->first < end) {
        runs.emplace_back(run->first, run->second);
        run = remove(run);
    }
}

void ChunkFreeRuns::takeFreedBy(uint64_t milliseconds, std::vector<std::pair<char*, ChunkFreeRun>>& runs) {
    RunMap::iterator run = _runs.begin();
    while (run != _runs.end()) {
        if (run->second._freedMilliseconds <= milliseconds) {
            runs.emplace_back(run->first, run->second);
            run = remove(run);
        } else {
            ++run;
        }
    }
}

void ChunkFreeRuns::add(char* begin, ChunkFreeRun run) {
    const size_t bin = getBin(run._bytes);
    BinRuns& binRuns = _bins[bin];

    if (_spareRunNodes.empty()) {
        _runs.emplace(begin, run);
        binRuns.emplace(begin, run._bytes);

        const size_t nodeCount = _runs.size();
        if (_spareRunNodes.capacity() < nodeCount) {
            _spareRunNodes.reserve(2 * nodeCount);
            _spareBinNodes.reserve(2 * nodeCount);
        }
    } else {
        RunMap::node_type runNode = std::move(_spareRunNodes.back());
        _spareRunNodes.pop_back();
        runNode.key() = begin;
        runNode.mapped() = run;
        _runs.insert(std::move(runNode));

        BinRuns::node_type binNode = std::move(_spareBinNodes.back());
        _spareBinNodes.pop_back();
        binNode.value() = {begin, run._bytes};
        binRuns.insert(std::move(binNode));
    }

    _filledBins |= uint64_t {1} << bin;
    _bytes += run._bytes;
}

ChunkFreeRuns::RunMap::iterator ChunkFreeRuns::remove(RunMap::iterator run) {
    const size_t bin = getBin(run->second._bytes);
    BinRuns& binRuns = _bins[bin];

    _spareBinNodes.push_back(binRuns.extract({run->first, run->second._bytes}));
    if (binRuns.empty()) {
        _filledBins &= ~(uint64_t {1} << bin);
    }

    _bytes -= run->second._bytes;

    const RunMap::iterator next = std::next(run);
    _spareRunNodes.push_back(_runs.extract(run));

    return next;
}

// Bins of 1, 2, 3 and 4 units, then four per doubling: 5, 6, 7, 8, 10, 12, 14, 16, 20 ... A run
// goes to the bin of the largest size it reaches
size_t ChunkFreeRuns::getBin(size_t bytes) {
    const size_t units = bytes / BIN_UNIT_BYTES;
    bioassert(units != 0, "ChunkFreeRuns::getBin: a run of {} bytes", bytes);

    if (units <= 4) {
        return units - 1;
    }

    const size_t power = static_cast<size_t>(std::bit_width(units)) - 1;
    const size_t quarter = size_t {1} << (power - 2);
    const size_t bin = 4 * power - 5 + (units - (size_t {1} << power)) / quarter;
    bioassert(bin < BIN_COUNT, "ChunkFreeRuns::getBin: a run of {} bytes", bytes);

    return bin;
}
