#include "IRRecordSettings.h"

using namespace db;

namespace {

bool keepsCollectedRecordsInTables = true;

}

bool IRRecordSettings::keepsCollectedRecords() {
    return keepsCollectedRecordsInTables;
}

void IRRecordSettings::setKeepsCollectedRecords(bool keeps) {
    keepsCollectedRecordsInTables = keeps;
}
