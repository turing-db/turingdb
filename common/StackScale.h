#pragma once

#include <stddef.h>

#include "AddressSanitizer.h"

namespace db {

// AddressSanitizer surrounds stack variables with redzones: the deepest query the parser
// accepts takes 880 KB of stack under it, against at most 384 KB without
#if defined(TURING_ADDRESS_SANITIZER)
inline constexpr size_t STACK_SCALE = 3;
#else
inline constexpr size_t STACK_SCALE = 1;
#endif

}
