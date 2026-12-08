#include "CorruptEncodingException.h"

using namespace db;

CorruptEncodingException::CorruptEncodingException(std::string&& msg)
    : FatalException(std::move(msg))
{
}

CorruptEncodingException::~CorruptEncodingException() noexcept {
}
