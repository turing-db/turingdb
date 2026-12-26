#pragma once

#include <stddef.h>
#include <stdint.h>

#include <array>
#include <map>
#include <set>
#include <utility>
#include <vector>

namespace db {

struct ChunkFreeRun {
    size_t _bytes {0};
    uint64_t _freedMilliseconds {0};
};

// Free runs of pages, by address and by size. A run added merges with the runs it touches, and
// a request takes the run at the lowest address that holds it, as jemalloc takes "the
// oldest/lowest extent that is large enough". The runs are binned by size, four bins per
// doubling, so the candidate of every bin above the request's is the first run in it.
class ChunkFreeRuns {
public:
    ChunkFreeRuns();
    ~ChunkFreeRuns();

    ChunkFreeRuns(const ChunkFreeRuns&) = delete;
    ChunkFreeRuns(ChunkFreeRuns&&) = delete;
    ChunkFreeRuns& operator=(const ChunkFreeRuns&) = delete;
    ChunkFreeRuns& operator=(ChunkFreeRuns&&) = delete;

    // A merged run keeps the earliest free time of its parts, so a merge never delays the
    // decay of what was freed first
    void insert(char* begin, ChunkFreeRun run);

    bool takeFirstFit(size_t bytes, char*& begin, ChunkFreeRun& run);
    void takeWithin(char* begin, char* end, std::vector<std::pair<char*, ChunkFreeRun>>& runs);
    void takeFreedBy(uint64_t milliseconds, std::vector<std::pair<char*, ChunkFreeRun>>& runs);

    size_t getBytes() const { return _bytes; }

private:
    using RunMap = std::map<char*, ChunkFreeRun>;
    using BinRuns = std::set<std::pair<char*, size_t>>;

    static constexpr size_t BIN_UNIT_BYTES = 4096;
    static constexpr size_t BIN_COUNT = 64;

    RunMap _runs;
    std::array<BinRuns, BIN_COUNT> _bins;
    uint64_t _filledBins {0};
    size_t _bytes {0};

    // The nodes of removed runs, for the next runs added, with room for every node made: once
    // the index has grown, taking and freeing blocks makes no heap allocation, as jemalloc and
    // TCMalloc recycle their extents' metadata
    std::vector<RunMap::node_type> _spareRunNodes;
    std::vector<BinRuns::node_type> _spareBinNodes;

    void add(char* begin, ChunkFreeRun run);
    RunMap::iterator remove(RunMap::iterator run);

    static size_t getBin(size_t bytes);
};

}
