#include "NLTranslator.h"

#include "NLOps.h"

#include "NLExecutor.h"
#include "NLStepBuffers.h"
#include "NLTranslatorChunkTypes.h"
#include "IRViewOwners.h"

#include "IRException.h"

using namespace db;

namespace nl = mlir::nl;

void NLTranslator::translateListRefs(nl::ListRefs refs, NLStmtContainer* body) {
    const mlir::Value listsValue = refs.getLists();
    const Column* const lists = getColumn(listsValue);
    if (isConstantColumn(lists)) {
        throw IRException("nl.list_refs reads a chunk of lists that carries rows");
    }

    const NLListHandlesFunction write = NLExecutor::selectListRefs(isNullableChunkType(listsValue.getType()));

    NLStepBuffers* const stepBuffers = _program->allocStepBuffers();
    ListSlotStorage& slots = stepBuffers->listSlots();
    setStepLifetime(slots.getLifetime(), refs->getBlock());

    if (mlir::Block* const elementsOwner = _viewOwners->getElementsOwner(refs.getResult())) {
        setStepLifetime(slots.getElementsLifetime(), elementsOwner);
    }

    NLListHandlesData* data = _program->allocFunctionData<NLListHandlesData>(lists,
                                                                             nullptr,
                                                                             allocColumn(refs.getResult()),
                                                                             write,
                                                                             stepBuffers);
    body->emplaceStmt(&NLExecutor::runListHandles, data);
}

void NLTranslator::translateJoinLists(nl::JoinLists join, NLStmtContainer* body) {
    const mlir::Value lhsValue = join.getLhs();
    const mlir::Value rhsValue = join.getRhs();
    const Column* const lhs = getColumn(lhsValue);
    const Column* const rhs = getColumn(rhsValue);
    if (isConstantColumn(lhs) || isConstantColumn(rhs)) {
        throw IRException("nl.join_lists reads chunks of handles that carry rows");
    }

    const NLListHandlesFunction write = NLExecutor::selectJoinLists(isNullableChunkType(lhsValue.getType()),
                                                                    isNullableChunkType(rhsValue.getType()));

    NLStepBuffers* const stepBuffers = _program->allocStepBuffers();
    setStepLifetime(stepBuffers->listSlots().getLifetime(), join->getBlock());

    NLListHandlesData* data = _program->allocFunctionData<NLListHandlesData>(lhs,
                                                                             rhs,
                                                                             allocColumn(join.getResult()),
                                                                             write,
                                                                             stepBuffers);
    body->emplaceStmt(&NLExecutor::runListHandles, data);
}

void NLTranslator::translateLayOutLists(nl::LayOutLists layOut, NLStmtContainer* body) {
    const mlir::Value handlesValue = layOut.getHandles();
    const Column* const handles = getColumn(handlesValue);
    if (isConstantColumn(handles)) {
        throw IRException("nl.lay_out_lists reads a chunk of handles that carries rows");
    }

    const NLLayOutListsFunction function = NLExecutor::selectLayOutLists(isNullableChunkType(handlesValue.getType()));

    NLLayOutListsData* data = _program->allocFunctionData<NLLayOutListsData>(handles,
                                                                             allocColumn(layOut.getResult()),
                                                                             function,
                                                                             _program->allocStepBuffers());
    body->emplaceStmt(&NLExecutor::runLayOutLists, data);
}
