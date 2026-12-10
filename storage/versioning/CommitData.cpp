#include "CommitData.h"

using namespace db;

void CommitData::forgetStatistics() {
    _branchingCache.clear();
    _statistics.reset();
}
