#include "Dataframe.h"

#include <algorithm>
#include <sstream>

#include "columns/Column.h"

using namespace db;

Dataframe::Dataframe() = default;

Dataframe::~Dataframe() = default;

void Dataframe::clear() {
    for (const NamedColumn& column : _columns) {
        column.getColumn()->clear();
    }

    _declaredRowCount.reset();
}

void Dataframe::addColumn(Column* column, std::string_view name) {
    _columns.emplace_back(column, name);
}

size_t Dataframe::getLogicalRowCount() const {
    if (_declaredRowCount.has_value()) {
        return *_declaredRowCount;
    }

    size_t maxSize = 0;
    for (const NamedColumn& column : _columns) {
        maxSize = std::max(maxSize, column.getColumn()->size());
    }
    return maxSize;
}

void Dataframe::dump(std::ostream& out) const {
    if (_columns.empty()) {
        return;
    }

    std::vector<std::ostringstream> columnStreams(_columns.size());
    for (size_t i = 0; i < _columns.size(); ++i) {
        _columns[i].getColumn()->dump(columnStreams[i]);
    }

    std::vector<std::vector<std::string>> columnLines;
    columnLines.reserve(_columns.size());
    size_t maxLines = 0;

    for (auto& ss : columnStreams) {
        std::vector<std::string> lines;
        std::string line;
        std::istringstream in(ss.str());
        while (std::getline(in, line)) {
            lines.push_back(line);
        }
        maxLines = std::max(maxLines, lines.size());
        columnLines.push_back(std::move(lines));
    }

    for (size_t i = 0; i < _columns.size(); ++i) {
        out << "Column $" << i << '[' << _columns[i].getName() << ']'
            << "\t";
    }
    out << '\n';

    for (size_t row = 0; row < maxLines; ++row) {
        for (size_t columnIndex = 0; columnIndex < _columns.size(); ++columnIndex) {
            const auto& lines = columnLines[columnIndex];
            if (row < lines.size()) {
                out << lines[row];
            } else {
                out << "_";
            }
            out << "\t";
        }
        out << "\n";
    }
}
