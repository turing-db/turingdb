#pragma once

namespace db {

// Whether every '+' of two lists lowers to a join of list handles, where only a join reading a
// handle does otherwise. Process-wide, so that a test run can drive handles through every
// buffer and every reader of the suite.
struct IRListSettings {
    static bool joinsEveryList();
    static void setJoinsEveryList(bool joins);
};

}
