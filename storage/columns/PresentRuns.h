#pragma once

#include <stddef.h>
#include <stdint.h>

#include <algorithm>
#include <bit>
#include <iterator>

namespace db {

// A maximal run of present rows, from _first to _last excluded
struct PresentRun {
    size_t _first {0};
    size_t _last {0};
};

// The maximal runs of present rows in [beginRow, endRow) of a validity mask, read a word at a
// time. A null mask holds every row present. A range rather than a callback, so the loop over
// each run's rows stays in its caller's frame whatever GCC chooses to inline.
class PresentRuns {
public:
    class Iterator {
    public:
        Iterator(const uint64_t* words, size_t beginRow, size_t endRow)
            : _words(words),
            _row(beginRow),
            _endRow(endRow)
        {
            advance();
        }

        PresentRun operator*() const { return _run; }

        Iterator& operator++() {
            advance();
            return *this;
        }

        bool operator==(std::default_sentinel_t) const { return _run._first == _endRow; }

    private:
        static constexpr size_t WORD_BITS = 64;

        const uint64_t* _words {nullptr};
        size_t _row {0};
        size_t _endRow {0};
        PresentRun _run;

        void advance() {
            if (_words == nullptr) {
                _run = {_row, _endRow};
                _row = _endRow;
                return;
            }

            const size_t first = firstRowFrom<true>(_row);
            const size_t last = firstRowFrom<false>(first);

            _run = {first, last};
            _row = last;
        }

        // The first row from @param row on whose validity bit is Present, or the end row
        template <bool Present>
        size_t firstRowFrom(size_t row) const {
            while (row < _endRow) {
                const uint64_t word = _words[row / WORD_BITS];
                const uint64_t bits = (Present ? word : ~word) >> (row % WORD_BITS);

                if (bits != 0) {
                    return std::min(row + static_cast<size_t>(std::countr_zero(bits)), _endRow);
                }

                row = (row / WORD_BITS + 1) * WORD_BITS;
            }

            return _endRow;
        }
    };

    PresentRuns(const uint64_t* words, size_t beginRow, size_t endRow)
        : _words(words),
        _beginRow(beginRow),
        _endRow(endRow)
    {
    }

    Iterator begin() const { return Iterator(_words, _beginRow, _endRow); }
    std::default_sentinel_t end() const { return std::default_sentinel; }

private:
    const uint64_t* _words {nullptr};
    size_t _beginRow {0};
    size_t _endRow {0};
};

}
