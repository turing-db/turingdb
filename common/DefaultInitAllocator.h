#pragma once

#include <string.h>

#include <concepts>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>

namespace db {

// A std::vector over this allocator grows by resize without writing the elements it adds: an
// element constructed with no argument is default-initialised, which leaves a scalar unwritten.
// An element the vector moves when it grows may be one of those, which holds no value to read,
// so a trivially copyable element is copied as its bytes.
template <typename T>
class DefaultInitAllocator : public std::allocator<T> {
public:
    template <typename U>
    struct rebind {
        using other = DefaultInitAllocator<U>;
    };

    DefaultInitAllocator() noexcept {
    }

    template <typename U>
    DefaultInitAllocator(const DefaultInitAllocator<U>&) noexcept {
    }

    template <typename U>
    void construct(U* pointer) noexcept(std::is_nothrow_default_constructible_v<U>) {
        ::new (static_cast<void*>(pointer)) U;
    }

    template <typename U, typename... Args>
    void construct(U* pointer, Args&&... args) {
        std::allocator_traits<std::allocator<T>>::construct(*this, pointer, std::forward<Args>(args)...);
    }

    template <typename U, typename Source>
        requires std::is_trivially_copyable_v<U> && std::same_as<std::remove_cvref_t<Source>, U>
    void construct(U* pointer, Source&& source) noexcept {
        memcpy(static_cast<void*>(pointer), std::addressof(source), sizeof(U));
    }
};

}
