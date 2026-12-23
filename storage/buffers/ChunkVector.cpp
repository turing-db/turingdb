#include "ChunkVector.h"

#include <string>

#include "FatalException.h"

using namespace db;

void db::throwChunkVectorLengthError(const char* operation) {
    throw FatalException("TrivialChunkVector::" + std::string(operation) + ": the size exceeds max_size()");
}

void db::throwChunkVectorOutOfRange(size_t index, size_t size) {
    throw FatalException("TrivialChunkVector::at: index " + std::to_string(index) + " is out of a vector of size " + std::to_string(size));
}
