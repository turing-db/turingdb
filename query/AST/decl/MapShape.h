#pragma once

#include <span>
#include <string_view>
#include <vector>

#include "decl/ExprType.h"

namespace db {

class CypherAST;

/**
 * @brief The keys a map literal spells, and what the analyzer knows of the value under
 * each one.
 *
 * A map read out of a property, a parameter or a projection holds whatever keys its row
 * gave it, so a key read of one is typed row by row. A map the query writes as
 * `{arrival: t, path: p}` holds the same keys on every row, each under the type of the
 * expression it was written with: `m.arrival` is then the integer `t` is. The shape rides
 * the type of the map, and of a list whose innermost elements are such maps.
 */
class MapShape {
public:
    friend CypherAST;

    struct Field {
        std::string_view _name;
        ExprType _type;
    };

    static MapShape* create(CypherAST* ast);

    void addField(std::string_view name, const ExprType& type);

    std::span<const Field> fields() const { return _fields; }

    // The field under @param name, or null for a key the map does not hold
    const Field* findField(std::string_view name) const;

private:
    std::vector<Field> _fields;

    MapShape();
    ~MapShape();
};

}
