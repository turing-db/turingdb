#include "IRListSettings.h"

using namespace db;

namespace {

bool joinsEveryListByHandle = false;

}

bool IRListSettings::joinsEveryList() {
    return joinsEveryListByHandle;
}

void IRListSettings::setJoinsEveryList(bool joins) {
    joinsEveryListByHandle = joins;
}
