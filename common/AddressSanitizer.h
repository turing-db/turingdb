#pragma once

// GCC announces ASan with __SANITIZE_ADDRESS__, clang only through __has_feature
#if defined(__SANITIZE_ADDRESS__)
#define TURING_ADDRESS_SANITIZER 1
#elif defined(__has_feature)
#if __has_feature(address_sanitizer)
#define TURING_ADDRESS_SANITIZER 1
#endif
#endif
