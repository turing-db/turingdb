#pragma once

#include <concepts>

#include "AllowedKinds.h"
#include "ColumnVector.h"
#include "ColumnOptVector.h"
#include "ColumnConst.h"
#include "ColumnSet.h"
#include "PairColumnKind.h"

#include "FatalException.h"
#include "columns/ContainerKind.h"

namespace db {

#define CASE_DOUBLE_DISPATCH(LHS, RHS)                                                   \
    case PairColumnKind::code(ContainerKind::code<LHS>(), ContainerKind::code<RHS>()): { \
        if constexpr (!ExcludedContainers::template contains<LHS>()                      \
                      && !ExcludedContainers::template contains<RHS>()) {                \
            dispatchInternal<LHS, RHS>(lhs, rhs, fn);                                    \
        } else {                                                                         \
            unsupported(lhs, rhs, fn);                                                   \
        }                                                                                \
    } break;

#define CASE_SINGLE_DISPATCH(Operand)                                      \
    case ContainerKind::code<Operand>(): {                                 \
        if constexpr (!ExcludedContainers::template contains<Operand>()) { \
            dispatchInternal<Operand>(operand, fn);                        \
        } else {                                                           \
            unsupported(operand, fn);                                      \
        }                                                                  \
    } break;

template <TupleExact AllowedInternalTypes,
          class Functor,
          class ExcludedContainers = ExcludedContainers<>>
class ColumnSingleDispatcher {

    using Fn = void (*)(const Column*, Functor&);

    static void unsupported(const Column* c, Functor&) {
        throw FatalException(fmt::format(
            "Unsupported unary operation on column of type {}", c->getTypeName()));
    }

public:
    static void dispatch(const Column* operand, Functor& fn) {
        const ContainerKind::Code containerKind = ColumnKind::extractContainerKind(operand->getKind());

        using Dummy = size_t;

        switch (containerKind) {
            CASE_SINGLE_DISPATCH(ColumnVector<Dummy>)
            CASE_SINGLE_DISPATCH(ColumnOptVector<Dummy>)
            CASE_SINGLE_DISPATCH(ColumnConst<Dummy>)
            CASE_SINGLE_DISPATCH(ColumnSet<Dummy>)

            default: {
                throw FatalException("Unknown container kind");
            }
        }
    }

private:
    // Unwraps the tuple of types
    // This is to avoid having to instantiate a std::tuple<...>
    // which would require all its members to have constexpr 
    // constructor/destructor
    template <typename T>
    struct UnwrappedTypes {};

    template <typename ...Ts>
    struct UnwrappedTypes<std::tuple<Ts...>> {
        using Tuple = std::tuple<Ts...>;
    };

    template <class OperandRaw>
    static void dispatchInternal(const Column* operand, Functor& fn) {
        using Container = OuterTypeHelper<OperandRaw>::type;

        const auto i = ColumnKind::extractInternalKind(operand->getKind());

        static constexpr auto table = makeTable<Container::template type>(UnwrappedTypes<AllowedInternalTypes>{});
        table[i](operand, fn);
    }

    static constexpr std::size_t N = InternalKind::Types::count();

    template <typename ColumnType>
    static void invoke(const Column* operand, Functor& fn) {
        fn(static_cast<const ColumnType*>(operand));
    }

    template <template <typename> class Container, typename T>
    static consteval void installFuncs(std::array<Fn, N + 1>& t) {
        if constexpr (ColumnSupportsInternal<Container, T>) {
            using ColumnType = ColumnForKindT<Container, T>;
            constexpr auto i = ColumnKind::extractInternalKind(ColumnType::staticKind());
            t[i] = &invoke<ColumnType>;
        }
    }

    template <template <typename> class Container, typename... Types>
    static consteval auto makeTable(UnwrappedTypes<std::tuple<Types...>>) {
        std::array<Fn, N + 1> t {};

        for (std::size_t i = 0; i <= N; ++i) {
            t[i] = &unsupported;
        }

        (installFuncs<Container, Types>(t), ...);
        return t;
    }
};

template <KindPairListExact AllowedPairs, class Functor, class ExcludedContainers = ExcludedContainers<>>
class ColumnDoubleDispatcher {
    using Fn = void (*)(const Column*, const Column*, Functor&);

    static void unsupported(const Column* c1, const Column* c2, Functor&) {
        throw FatalException(
            fmt::format("Unsupported binary operation of columns of kinds {} and {}.",
                        c1->getTypeName(), c2->getTypeName()));
    }

public:
    static void dispatch(const Column* lhs, const Column* rhs, Functor& fn) {
        const ContainerKind::Code lkind = ColumnKind::extractContainerKind(lhs->getKind());
        const ContainerKind::Code rkind = ColumnKind::extractContainerKind(rhs->getKind());
        const PairColumnKind::Code pairKind = PairColumnKind::code(lkind, rkind);

        using Dummy = size_t;

        switch (pairKind) {
            // Vector vs X
            CASE_DOUBLE_DISPATCH(ColumnVector<Dummy>, ColumnVector<Dummy>)
            CASE_DOUBLE_DISPATCH(ColumnVector<Dummy>, ColumnOptVector<Dummy>)
            CASE_DOUBLE_DISPATCH(ColumnVector<Dummy>, ColumnConst<Dummy>)
            CASE_DOUBLE_DISPATCH(ColumnVector<Dummy>, ColumnSet<Dummy>)

            // OptVector vs X
            CASE_DOUBLE_DISPATCH(ColumnOptVector<Dummy>, ColumnVector<Dummy>)
            CASE_DOUBLE_DISPATCH(ColumnOptVector<Dummy>, ColumnOptVector<Dummy>)
            CASE_DOUBLE_DISPATCH(ColumnOptVector<Dummy>, ColumnConst<Dummy>)
            CASE_DOUBLE_DISPATCH(ColumnOptVector<Dummy>, ColumnSet<Dummy>)

            // Const vs X
            CASE_DOUBLE_DISPATCH(ColumnConst<Dummy>, ColumnVector<Dummy>)
            CASE_DOUBLE_DISPATCH(ColumnConst<Dummy>, ColumnOptVector<Dummy>)
            CASE_DOUBLE_DISPATCH(ColumnConst<Dummy>, ColumnConst<Dummy>)
            CASE_DOUBLE_DISPATCH(ColumnConst<Dummy>, ColumnSet<Dummy>)

            // Set vs X
            CASE_DOUBLE_DISPATCH(ColumnSet<Dummy>, ColumnVector<Dummy>)
            CASE_DOUBLE_DISPATCH(ColumnSet<Dummy>, ColumnOptVector<Dummy>)
            CASE_DOUBLE_DISPATCH(ColumnSet<Dummy>, ColumnConst<Dummy>)
            CASE_DOUBLE_DISPATCH(ColumnSet<Dummy>, ColumnSet<Dummy>)

            default: {
                throw FatalException("Unknown pair column kind");
            }
        }
    }

private:
    template <class LhsRaw, class RhsRaw>
    static void dispatchInternal(const Column* lhs, const Column* rhs, Functor& fn) {
        using LhsContainer = OuterTypeHelper<LhsRaw>::type;
        using RhsContainer = OuterTypeHelper<RhsRaw>::type;

        const auto li = ColumnKind::extractInternalKind(lhs->getKind());
        const auto ri = ColumnKind::extractInternalKind(rhs->getKind());

        static constexpr auto table = makeTableLR<LhsContainer::template type, RhsContainer::template type>(AllowedPairs {});
        table[li][ri](lhs, rhs, fn);
    }

    static constexpr std::size_t N = InternalKind::Types::count();

    template <typename LhsColumn, typename RhsColumn>
    static void invokeLR(const Column* lhs, const Column* rhs, Functor& fn) {
        const LhsColumn* l = static_cast<const LhsColumn*>(lhs);
        const RhsColumn* r = static_cast<const RhsColumn*>(rhs);
        fn(l, r);
    }

    template <template <typename> class LhsContainer, template <typename> class RhsContainer, typename LK, typename RK>
    static consteval void installLRSide(std::array<std::array<Fn, N + 1>, N + 1>& t) {
        if constexpr (ColumnSupportsInternal<LhsContainer, LK> && ColumnSupportsInternal<RhsContainer, RK>) {
            using LhsColumn = ColumnForKindT<LhsContainer, LK>;
            using RhsColumn = ColumnForKindT<RhsContainer, RK>;
            constexpr auto li = ColumnKind::extractInternalKind(LhsColumn::staticKind());
            constexpr auto ri = ColumnKind::extractInternalKind(RhsColumn::staticKind());
            t[li][ri] = &invokeLR<LhsColumn, RhsColumn>;
        }
    }

    template <template <typename> class LhsContainer, template <typename> class RhsContainer, typename LK, typename RK>
    static consteval void installLRPair(std::array<std::array<Fn, N + 1>, N + 1>& t) {
        installLRSide<LhsContainer, RhsContainer, LK, RK>(t);

        if constexpr (takesThePair<LhsContainer, RhsContainer, RK, LK>()) {
            installLRSide<LhsContainer, RhsContainer, RK, LK>(t);
        }
    }

    template <template <typename> class LhsContainer, template <typename> class RhsContainer, typename LK, typename RK>
    static consteval bool takesThePair() {
        if constexpr (ColumnSupportsInternal<LhsContainer, LK> && ColumnSupportsInternal<RhsContainer, RK>) {
            return std::invocable<Functor&, const ColumnForKindT<LhsContainer, LK>*, const ColumnForKindT<RhsContainer, RK>*>;
        } else {
            return false;
        }
    }

    template <template <typename> class LhsContainer, template <typename> class RhsContainer, typename... Pairs>
    static consteval auto makeTableLR(KindPairList<Pairs...>) {
        std::array<std::array<Fn, N + 1>, N + 1> t {};

        for (std::size_t i = 0; i <= N; ++i) {
            for (std::size_t j = 0; j <= N; ++j) {
                t[i][j] = &unsupported;
            }
        }

        (installLRPair<LhsContainer, RhsContainer, typename Pairs::Lhs, typename Pairs::Rhs>(t), ...);
        return t;
    }
};

}
