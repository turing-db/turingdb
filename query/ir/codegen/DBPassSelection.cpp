#include "DBPassSelection.h"

#include <algorithm>
#include <string>

#include "DBPassPipeline.h"
#include "TuringException.h"

using namespace db;

DBPassSelection::DBPassSelection()
    : _bisectLimit(DBPassPipeline::getPassCount())
{
}

DBPassSelection::~DBPassSelection() {
}

void DBPassSelection::disablePosition(size_t position) {
    const size_t passCount = DBPassPipeline::getPassCount();
    if (position >= passCount) {
        throw TuringException("Pass position " + std::to_string(position)
                              + " is past the pipeline, which has " + std::to_string(passCount) + " passes");
    }

    _disabledPositions.push_back(position);
}

void DBPassSelection::setBisectLimit(size_t limit) {
    const size_t passCount = DBPassPipeline::getPassCount();
    if (limit > passCount) {
        throw TuringException("Bisect limit " + std::to_string(limit)
                              + " is past the pipeline, which has " + std::to_string(passCount) + " passes");
    }

    _bisectLimit = limit;
}

bool DBPassSelection::selectsEveryPass() const {
    return _disabledPositions.empty() && _bisectLimit == DBPassPipeline::getPassCount();
}

bool DBPassSelection::isSelected(size_t position) const {
    if (position >= _bisectLimit) {
        return false;
    }

    return std::ranges::find(_disabledPositions, position) == _disabledPositions.end();
}
