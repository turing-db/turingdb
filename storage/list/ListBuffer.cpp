#include "ListBuffer.h"

#include <string.h>

#include <algorithm>
#include <ranges>
#include <type_traits>
#include <vector>

#include "CellTag.h"
#include "ListByteBuffer.h"
#include "CellView.h"
#include "CellUtils.h"

using namespace db;

namespace {

size_t elementValueSize(const CellView element) {
    const CellTagDispatcher dispatch {element.getTag()};
    return dispatch.execute([]<typename T>(auto&&) { return sizeof(T); }, element);
}

}

template <size_t N>
ListView ListBuffer<N>::insert(std::span<const ListItemVariant> elements) {
    // For each element, calculate the bytes taken by the tag + the raw bytes of the type
    size_t numBytes = 0;
    {
        const auto sizeOf = [](auto&& typed) -> size_t { return sizeof(typed); };
        for (const ListItemVariant& item : elements) {
            numBytes += ListByteBuffer<N>::tagSize();
            numBytes += std::visit(sizeOf, item);
        }
    }

    const size_t numElements = elements.size();

    // Ensure all the elements we are about to write are stored contigously
    _elements.reserveContiguous(numBytes);
    // Ensure all the views we are about to write are stored contigously
    _views.reserveContiguous(numElements);

    // Before writing, calculate the address at which this list will start
    const CellView* listStart = _views.nextPtr();

    const auto write = [this](auto&& typed) -> void {
        using T = std::decay_t<decltype(typed)>;

        const CellTag tag = TypeToCellTag<T>::Tag;
        const CellView view = _elements.write(tag, typed);
        _views.write(view);
    };

    for (const ListItemVariant& item : elements) {
        std::visit(write, item);
    }

    return ListView {listStart, numElements};
}

template <size_t N>
CellView ListBuffer<N>::insertCell(const ListItemVariant& element) {
    const auto write = [this](const auto& typed) -> CellView {
        using T = std::decay_t<decltype(typed)>;

        _elements.reserveContiguous(ListByteBuffer<N>::tagSize() + sizeof(T));

        return _elements.write(TypeToCellTag<T>::Tag, typed);
    };

    return std::visit(write, element);
}

template <size_t N>
CellView ListBuffer<N>::copyCell(CellView element) {
    const size_t numBytes = ListByteBuffer<N>::tagSize() + elementValueSize(element);

    std::byte* start = _elements.reserveAndCommit(numBytes);
    std::memcpy(start, element.getData(), numBytes);

    return CellView {start};
}

template <size_t N>
ListWriteCursor ListBuffer<N>::reserveList(size_t numElements, size_t valueBytes) {
    const size_t numBytes = numElements * ListByteBuffer<N>::tagSize() + valueBytes;

    // Reserve and commit both stores up front so the raw writes that follow never relocate
    // the bytes or the views: the cursor's pointers and ListView stay valid as it is filled
    // in, and any later reservation lands after this region rather than inside it.
    std::byte* elementWritePtr = _elements.reserveAndCommit(numBytes);
    CellView* viewWritePtr = _views.reserveAndCommit(numElements);

    return ListWriteCursor {
        ListView {viewWritePtr, numElements},
        elementWritePtr,
        viewWritePtr,
    };
}

template <size_t N>
ListView ListBuffer<N>::concatenate(ListView a, ListView b) {
    const size_t numElements = a.size() + b.size();

    size_t valueBytes = 0;
    for (const CellView element : a) {
        valueBytes += elementValueSize(element);
    }
    for (const CellView element : b) {
        valueBytes += elementValueSize(element);
    }

    ListWriteCursor cursor = reserveList(numElements, valueBytes);
    constexpr size_t tagSize = decltype(_elements)::tagSize();

    for (const CellView element : a) {
        const size_t numBytes = tagSize + elementValueSize(element);
        cursor.writeRaw(element.getData(), numBytes);
    }
    for (const CellView element : b) {
        const size_t numBytes = tagSize + elementValueSize(element);
        cursor.writeRaw(element.getData(), numBytes);
    }

    return cursor.getView();
}

template <size_t N>
ListView ListBuffer<N>::reverse(ListView list) {
    return writeElements(std::views::reverse(list.elements()));
}

template <size_t N>
ListView ListBuffer<N>::gather(std::span<const CellView> elements) {
    return writeElements(elements);
}

template <size_t N>
template <typename Elements>
ListView ListBuffer<N>::writeElements(const Elements& elements) {
    size_t valueBytes = 0;
    for (const CellView element : elements) {
        valueBytes += elementValueSize(element);
    }

    ListWriteCursor cursor = reserveList(std::ranges::size(elements), valueBytes);
    constexpr size_t tagSize = decltype(_elements)::tagSize();

    for (const CellView element : elements) {
        const size_t numBytes = tagSize + elementValueSize(element);
        cursor.writeRaw(element.getData(), numBytes);
    }

    return cursor.getView();
}

template <size_t N>
ListView ListBuffer<N>::copy(ListView list) {
    const auto holdsItsValueInline = [](CellView element) { return holdsItsValue(element.getTag()); };
    if (std::ranges::all_of(list, holdsItsValueInline)) {
        return writeElements(list.elements());
    }

    std::vector<ListItemVariant> elements;
    elements.reserve(list.size());

    for (const CellView element : list) {
        elements.push_back(ownedItem(element));
    }

    return insert(elements);
}

template <size_t N>
CellView ListBuffer<N>::copy(CellView element) {
    return insertCell(ownedItem(element));
}

template <size_t N>
typename ListBuffer<N>::ListItemVariant ListBuffer<N>::ownedItem(CellView element) {
    const auto asVariant = [this]<typename T>(const CellView view) -> ListItemVariant {
        if constexpr (std::same_as<T, ListView>) {
            return copy(view.getAs<ListView>());
        } else {
            return view.getAs<T>();
        }
    };

    const CellTagDispatcher dispatcher {element.getTag()};

    return dispatcher.execute(asVariant, element);
}

template <size_t N>
void ListBuffer<N>::clear() {
    _elements.clear();
    _views.clear();
}

namespace db {
template class ListBuffer<>;
}
