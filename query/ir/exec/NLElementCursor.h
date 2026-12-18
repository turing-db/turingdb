#pragma once

#include <stddef.h>
#include <algorithm>
#include <vector>

#include "NLProgram.h"

namespace db {

// The cursor an unwind loop and a list comprehension both walk: every (row, element) pair
// of a source column in row order. A cell contributing nothing - a null, an empty list -
// is skipped, so it emits no row. The cursor is local to the walk, so one nested in an
// outer loop restarts on every one of its steps.
class NLElementCursor {
public:
    NLElementCursor(const Column* source, NLUnwindElementCountFunction elementCount)
        : _source(source),
        _elementCount(elementCount),
        _sourceRows(source->size())
    {
        setOpenRow(rowWithElementsFrom(0));
    }

    bool exhausted() const { return _sourceRow >= _sourceRows; }
    size_t getRow() const { return _sourceRow; }
    size_t getSourceRows() const { return _sourceRows; }

    // Takes the next @param chunkSize pairs, or what is left of them: the source row each
    // pair came from, and - for a source whose cells hold more than the element - which
    // element of its cell the pair took, which the emit handler reads.
    void fillChunk(size_t chunkSize, ChunkVector<size_t>& rows, ChunkVector<size_t>* positions) {
        // How many pairs a step takes is known only once its rows are opened: the buffers
        // start at the size the last step left, double, and are cut to the pairs taken
        size_t room = std::min(chunkSize, std::max(rows.size(), MIN_ROOM));
        resizeBuffers(room, rows, positions);

        size_t* rowsOut = rows.data();
        size_t* positionsOut = positions ? positions->data() : nullptr;

        // The walk is kept in locals: written through the cursor's fields, each pair would
        // be a write that may change them, and they would be read again after every one
        const size_t sourceRows = _sourceRows;
        OpenRow openRow {_sourceRow, _rowElements};
        size_t elementIndex = _elementIndex;

        size_t taken = 0;
        while (taken < chunkSize && openRow._row < sourceRows) {
            if (taken == room) {
                room = std::min(chunkSize, room * 2);
                resizeBuffers(room, rows, positions);

                rowsOut = rows.data();
                positionsOut = positions ? positions->data() : nullptr;
            }

            rowsOut[taken] = openRow._row;
            if (positionsOut) {
                positionsOut[taken] = elementIndex;
            }

            taken++;
            elementIndex++;

            if (elementIndex == openRow._elements) {
                elementIndex = 0;
                openRow = rowWithElementsFrom(openRow._row + 1);
            }
        }

        setOpenRow(openRow);
        _elementIndex = elementIndex;

        resizeBuffers(taken, rows, positions);
    }

    void skipRow() {
        _elementIndex = 0;
        setOpenRow(rowWithElementsFrom(_sourceRow + 1));
    }

private:
    struct OpenRow {
        size_t _row {0};
        size_t _elements {0};
    };

    static constexpr size_t MIN_ROOM = 64;

    const Column* _source {nullptr};
    NLUnwindElementCountFunction _elementCount {nullptr};
    size_t _sourceRows {0};
    size_t _sourceRow {0};
    size_t _elementIndex {0};
    size_t _rowElements {0};

    static void resizeBuffers(size_t size, ChunkVector<size_t>& rows, ChunkVector<size_t>* positions) {
        rows.resize(size);

        if (positions) {
            positions->resize(size);
        }
    }

    // The first row from @param row on that holds an element, with how many it holds
    OpenRow rowWithElementsFrom(size_t row) const {
        while (row < _sourceRows) {
            const size_t elements = _elementCount(_source, row);
            if (elements > 0) {
                return OpenRow {row, elements};
            }

            row++;
        }

        return OpenRow {row, 0};
    }

    void setOpenRow(OpenRow row) {
        _sourceRow = row._row;
        _rowElements = row._elements;
    }
};

}
