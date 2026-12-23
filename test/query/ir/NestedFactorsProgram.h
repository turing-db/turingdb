#pragma once

#include <stddef.h>

#include <string>

namespace turing::test {

// A program whose factor 0 hops out of its key and whose factor i joins factor i - 1 twice, the
// last factor joined to every node: a walk entering a factor at each join reaching it enters
// factor 0 2^depth times
void writeNestedFactorsProgram(size_t depth, std::string& program);

}
