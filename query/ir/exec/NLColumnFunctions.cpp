#include "NLColumnFunctions.h"

using namespace db;

NLCopiedColumn::NLCopiedColumn(const Column* input, Column* output, NLCopyFunction copy)
    : _input(input),
    _output(output),
    _copy(copy)
{
}
