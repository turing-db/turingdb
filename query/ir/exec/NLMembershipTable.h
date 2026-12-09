#pragma once

#include "columns/ListMembership.h"
#include "list/ListView.h"

namespace db {

// The table nl.membership_table builds of one list, which every nl.in_table naming it reads
// until the list is computed again. It is empty for a null list or one too short to hash.
class NLMembershipTable {
public:
    NLMembershipTable();
    ~NLMembershipTable();

    bool isHashed() const { return _hashed; }
    const ListMembership& getMembership() const { return _membership; }

    void build(ListView list);
    void clear();

private:
    ListMembership _membership;
    bool _hashed {false};
};

}
