#pragma once

#include <stddef.h>
#include <stdint.h>
#include <string.h>

#include <algorithm>
#include <initializer_list>
#include <iterator>
#include <memory>
#include <type_traits>
#include <utility>
#include <vector>

#include "ChunkAllocator.h"
#include "ChunkCache.h"

namespace db {

[[noreturn]] void throwChunkVectorLengthError(const char* operation);
[[noreturn]] void throwChunkVectorOutOfRange(size_t index, size_t size);

// std::vector's interface and growth over chunk-cache blocks, for trivially copyable values.
// libstdc++ moves and fills a vector with memmove and memset only under std::allocator: under
// ChunkAllocator it copies one element at a time, and the column kernels ran 5 to 14% more
// instructions. The growth stays inline: moved out of line, it cost the edge loops 5%.
template <typename T>
class TrivialChunkVector {
public:
    using value_type = T;
    using size_type = size_t;
    using difference_type = ptrdiff_t;
    using reference = T&;
    using const_reference = const T&;
    using pointer = T*;
    using const_pointer = const T*;
    using iterator = T*;
    using const_iterator = const T*;
    using reverse_iterator = std::reverse_iterator<T*>;
    using const_reverse_iterator = std::reverse_iterator<const T*>;

    static_assert(std::is_trivially_copyable_v<T>, "A TrivialChunkVector moves its values with memcpy");
    static_assert(alignof(T) <= __STDCPP_DEFAULT_NEW_ALIGNMENT__,
                  "ChunkCache aligns a block under 64 KiB as operator new does");

    TrivialChunkVector() noexcept
    {
    }

    explicit TrivialChunkVector(size_type count)
    {
        if (count != 0) {
            allocateExactly(count);
            std::uninitialized_value_construct_n(_begin, count);
            _end = _begin + count;
        }
    }

    TrivialChunkVector(size_type count, const T& value)
    {
        if (count != 0) {
            allocateExactly(count);
            std::uninitialized_fill_n(_begin, count, value);
            _end = _begin + count;
        }
    }

    template <std::forward_iterator Iterator>
    TrivialChunkVector(Iterator first, Iterator last)
    {
        const size_type count = static_cast<size_type>(std::distance(first, last));
        if (count != 0) {
            allocateExactly(count);
            _end = std::uninitialized_copy(first, last, _begin);
        }
    }

    TrivialChunkVector(std::initializer_list<T> values)
        : TrivialChunkVector(values.begin(), values.end())
    {
    }

    TrivialChunkVector(const TrivialChunkVector& other)
        : TrivialChunkVector(other.begin(), other.end())
    {
    }

    TrivialChunkVector(TrivialChunkVector&& other) noexcept
        : _begin(other._begin),
        _end(other._end),
        _capacityEnd(other._capacityEnd)
    {
        other._begin = nullptr;
        other._end = nullptr;
        other._capacityEnd = nullptr;
    }

    ~TrivialChunkVector()
    {
        release();
    }

    TrivialChunkVector& operator=(const TrivialChunkVector& other) {
        if (this != &other) {
            assign(other.begin(), other.end());
        }

        return *this;
    }

    TrivialChunkVector& operator=(TrivialChunkVector&& other) noexcept {
        if (this != &other) {
            release();

            _begin = other._begin;
            _end = other._end;
            _capacityEnd = other._capacityEnd;

            other._begin = nullptr;
            other._end = nullptr;
            other._capacityEnd = nullptr;
        }

        return *this;
    }

    TrivialChunkVector& operator=(std::initializer_list<T> values) {
        assign(values.begin(), values.end());
        return *this;
    }

    iterator begin() noexcept { return _begin; }
    const_iterator begin() const noexcept { return _begin; }
    iterator end() noexcept { return _end; }
    const_iterator end() const noexcept { return _end; }
    const_iterator cbegin() const noexcept { return _begin; }
    const_iterator cend() const noexcept { return _end; }
    reverse_iterator rbegin() noexcept { return reverse_iterator(_end); }
    const_reverse_iterator rbegin() const noexcept { return const_reverse_iterator(_end); }
    reverse_iterator rend() noexcept { return reverse_iterator(_begin); }
    const_reverse_iterator rend() const noexcept { return const_reverse_iterator(_begin); }
    const_reverse_iterator crbegin() const noexcept { return const_reverse_iterator(_end); }
    const_reverse_iterator crend() const noexcept { return const_reverse_iterator(_begin); }

    size_type size() const noexcept { return static_cast<size_type>(_end - _begin); }
    size_type capacity() const noexcept { return static_cast<size_type>(_capacityEnd - _begin); }
    size_type max_size() const noexcept { return static_cast<size_type>(PTRDIFF_MAX) / sizeof(T); }
    bool empty() const noexcept { return _begin == _end; }

    T* data() noexcept { return _begin; }
    const T* data() const noexcept { return _begin; }

    reference operator[](size_type index) noexcept { return _begin[index]; }
    const_reference operator[](size_type index) const noexcept { return _begin[index]; }

    reference at(size_type index) {
        if (index >= size()) {
            throwChunkVectorOutOfRange(index, size());
        }

        return _begin[index];
    }

    const_reference at(size_type index) const {
        if (index >= size()) {
            throwChunkVectorOutOfRange(index, size());
        }

        return _begin[index];
    }

    reference front() noexcept { return *_begin; }
    const_reference front() const noexcept { return *_begin; }
    reference back() noexcept { return *(_end - 1); }
    const_reference back() const noexcept { return *(_end - 1); }

    void clear() noexcept { _end = _begin; }

    void reserve(size_type count) {
        if (count > max_size()) {
            throwChunkVectorLengthError("reserve");
        }

        if (count > capacity()) {
            relocate(count, size(), 0, nullptr);
        }
    }

    void shrink_to_fit() {
        if (_end == _capacityEnd) {
            return;
        } else if (empty()) {
            replaceBlock(nullptr, 0, 0);
        } else {
            relocate(size(), size(), 0, nullptr);
        }
    }

    void resize(size_type count) {
        const size_type current = size();

        if (count > current) {
            if (count > capacity()) {
                relocate(grownCapacity(count - current), current, 0, nullptr);
            }

            std::uninitialized_value_construct_n(_end, count - current);
        }

        _end = _begin + count;
    }

    void resize(size_type count, const T& value) {
        const size_type current = size();

        if (count > current) {
            const T copy = value;

            if (count > capacity()) {
                relocate(grownCapacity(count - current), current, 0, nullptr);
            }

            std::uninitialized_fill_n(_end, count - current, copy);
        }

        _end = _begin + count;
    }

    T* appendUninitialized(size_type count) {
        if (count > static_cast<size_type>(_capacityEnd - _end)) {
            relocate(grownCapacity(count), size(), 0, nullptr);
        }

        T* first = _end;
        _end += count;
        return first;
    }

    void truncate(size_type count) {
        if (count > size()) {
            throwChunkVectorOutOfRange(count, size());
        }

        _end = _begin + count;
    }

    void push_back(const T& value) {
        if (_end != _capacityEnd) [[likely]] {
            std::construct_at(_end, value);
            ++_end;
            return;
        }

        appendGrowing(value);
    }

    template <typename... Arguments>
    reference emplace_back(Arguments&&... arguments) {
        if (_end != _capacityEnd) [[likely]] {
            T* element = std::construct_at(_end, std::forward<Arguments>(arguments)...);
            ++_end;
            return *element;
        }

        return appendGrowing(T(std::forward<Arguments>(arguments)...));
    }

    void pop_back() noexcept { --_end; }

    iterator insert(const_iterator position, const T& value) { return insert(position, 1, value); }

    iterator insert(const_iterator position, size_type count, const T& value) {
        const size_type offset = static_cast<size_type>(position - _begin);

        if (count != 0) {
            const T copy = value;
            makeGap(offset, count, nullptr);
            std::uninitialized_fill_n(_begin + offset, count, copy);
        }

        return _begin + offset;
    }

    template <std::forward_iterator Iterator>
    iterator insert(const_iterator position, Iterator first, Iterator last) {
        const size_type offset = static_cast<size_type>(position - _begin);
        const size_type count = static_cast<size_type>(std::distance(first, last));

        if (count != 0) {
            constexpr bool copiesValues = std::contiguous_iterator<Iterator>
                                       && std::is_same_v<std::remove_cv_t<std::iter_value_t<Iterator>>, T>;
            if constexpr (copiesValues) {
                makeGap(offset, count, std::to_address(first));
            } else {
                makeGap(offset, count, nullptr);
                std::uninitialized_copy(first, last, _begin + offset);
            }
        }

        return _begin + offset;
    }

    iterator insert(const_iterator position, std::initializer_list<T> values) {
        return insert(position, values.begin(), values.end());
    }

    void assign(size_type count, const T& value) {
        const T copy = value;

        if (count > capacity()) {
            T* block = allocateBlock(count, "assign");
            std::uninitialized_fill_n(block, count, copy);
            replaceBlock(block, count, count);
        } else {
            std::fill_n(_begin, count, copy);
            _end = _begin + count;
        }
    }

    template <std::forward_iterator Iterator>
    void assign(Iterator first, Iterator last) {
        const size_type count = static_cast<size_type>(std::distance(first, last));

        if (count > capacity()) {
            T* block = allocateBlock(count, "assign");
            std::uninitialized_copy(first, last, block);
            replaceBlock(block, count, count);
        } else {
            _end = std::copy(first, last, _begin);
        }
    }

    void assign(std::initializer_list<T> values) { assign(values.begin(), values.end()); }

    iterator erase(const_iterator position) { return erase(position, position + 1); }

    iterator erase(const_iterator first, const_iterator last) {
        T* firstElement = _begin + (first - _begin);

        if (first != last) {
            const size_type tail = static_cast<size_type>(_end - last);
            if (tail != 0) {
                memmove(static_cast<void*>(firstElement), static_cast<const void*>(last), tail * sizeof(T));
            }

            _end -= (last - first);
        }

        return firstElement;
    }

    bool operator==(const TrivialChunkVector& other) const {
        return std::equal(begin(), end(), other.begin(), other.end());
    }

    void swap(TrivialChunkVector& other) noexcept {
        std::swap(_begin, other._begin);
        std::swap(_end, other._end);
        std::swap(_capacityEnd, other._capacityEnd);
    }

private:
    T* _begin {nullptr};
    T* _end {nullptr};
    T* _capacityEnd {nullptr};

    T* allocateBlock(size_type count, const char* operation) const {
        if (count > max_size()) {
            throwChunkVectorLengthError(operation);
        }

        return static_cast<T*>(ChunkCache::allocate(count * sizeof(T)));
    }

    void allocateExactly(size_type count) {
        _begin = allocateBlock(count, "construct");
        _end = _begin;
        _capacityEnd = _begin + count;
    }

    void release() noexcept {
        if (_begin != nullptr) {
            ChunkCache::deallocate(_begin, capacity() * sizeof(T));
        }
    }

    void replaceBlock(T* block, size_type count, size_type blockCapacity) noexcept {
        release();

        _begin = block;
        _end = block + count;
        _capacityEnd = block + blockCapacity;
    }

    size_type grownCapacity(size_type extra) const {
        const size_type current = size();

        if (max_size() - current < extra) {
            throwChunkVectorLengthError("grow");
        }

        const size_type grown = current + std::max(current, extra);
        return (grown < current || grown > max_size()) ? max_size() : grown;
    }

    // gapSource may point into the old block: it is copied before the old block is freed.
    void relocate(size_type newCapacity, size_type gapOffset, size_type gapCount, const T* gapSource) {
        const size_type used = size();
        T* block = allocateBlock(newCapacity, "grow");

        if (gapOffset != 0) {
            memcpy(static_cast<void*>(block), static_cast<const void*>(_begin), gapOffset * sizeof(T));
        }

        if (gapSource != nullptr) {
            memcpy(static_cast<void*>(block + gapOffset), static_cast<const void*>(gapSource), gapCount * sizeof(T));
        }

        if (used != gapOffset) {
            memcpy(static_cast<void*>(block + gapOffset + gapCount),
                   static_cast<const void*>(_begin + gapOffset),
                   (used - gapOffset) * sizeof(T));
        }

        replaceBlock(block, used + gapCount, newCapacity);
    }

    void makeGap(size_type offset, size_type count, const T* source) {
        if (count > static_cast<size_type>(_capacityEnd - _end)) {
            relocate(grownCapacity(count), offset, count, source);
            return;
        }

        const size_type tail = size() - offset;
        if (tail != 0) {
            memmove(static_cast<void*>(_begin + offset + count), static_cast<const void*>(_begin + offset), tail * sizeof(T));
        }

        if (source != nullptr) {
            memmove(static_cast<void*>(_begin + offset), static_cast<const void*>(source), count * sizeof(T));
        }

        _end += count;
    }

    reference appendGrowing(T value) {
        const size_type used = size();
        relocate(grownCapacity(1), used, 1, &value);
        return _begin[used];
    }
};

template <typename T>
using ChunkVector = std::conditional_t<std::is_trivially_copyable_v<T>,
                                       TrivialChunkVector<T>,
                                       std::vector<T, ChunkAllocator<T>>>;

}
