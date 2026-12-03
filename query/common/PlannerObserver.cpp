#include "PlannerObserver.h"

using namespace db;

PlannerObserver::~PlannerObserver() {
}

void PlannerObserver::onPassStarted(const PlannerPass& pass) {
}

void PlannerObserver::onPassEnded(const PlannerPass& pass, std::chrono::nanoseconds duration, bool changedTheIR, std::string_view moduleAfter) {
}

void PlannerObserver::onRemark(const PlannerPass& pass, const PlannerRemark& remark) {
}
