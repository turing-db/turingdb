#pragma once

#include "FatalException.h"

namespace db {

class CorruptEncodingException : public FatalException {
public:
    explicit CorruptEncodingException(std::string&& msg);
    ~CorruptEncodingException() noexcept override;
};

}
