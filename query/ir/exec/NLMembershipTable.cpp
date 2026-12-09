#include "NLMembershipTable.h"

using namespace db;

NLMembershipTable::NLMembershipTable() {
}

NLMembershipTable::~NLMembershipTable() {
}

void NLMembershipTable::build(ListView list) {
    _hashed = list.size() >= ListMembership::MIN_HASHED_SIZE;

    if (_hashed) {
        _membership.build(list);
    }
}

void NLMembershipTable::clear() {
    _hashed = false;
}
