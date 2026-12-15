#pragma once

namespace db {

// Whether a collect of records keeps each record in the table of its type and gathers the
// handles of the rows, rather than gathering the maps. Process-wide, so that a test run can
// gather the maps and hold the two to one answer.
struct IRRecordSettings {
    static bool keepsCollectedRecords();
    static void setKeepsCollectedRecords(bool keeps);
};

}
