#include "DBThreadContext.h"

#include "buffers/ChunkCache.h"

using namespace db;

void DBThreadContext::onWake() {
    ChunkCache::decayIdleBlocks(ChunkCache::readClockMilliseconds());
}
