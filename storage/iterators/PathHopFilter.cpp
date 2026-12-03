#include "PathHopFilter.h"

using namespace db;

PathHopFilter::PathHopFilter() {
}

PathHopFilter::~PathHopFilter() {
}

bool PathHopFilter::readsRepetition() const {
    return false;
}

bool PathHopFilter::readsSeedRow() const {
    return false;
}
