#pragma once

#include <stddef.h>
#include <algorithm>

namespace db {

// Runtime state of one LIMIT: the remaining row budget and how many rows the
// current innermost step should emit. nl.limit resets it, nl.limit_update is the
// sole mutator (called once per innermost step before nl.output), and the loops
// and nl.output only read it. emitThisStep is what output emits; remaining is
// what the loops test to early-exit.
class NLLimitState {
public:
    void reset(size_t budget) {
        NLLimitState* counter = getCounter();
        counter->_remaining = budget;
        counter->_emitThisStep = 0;
    }

    size_t getRemaining() const { return getCounter()->_remaining; }
    size_t getEmitThisStep() const { return getCounter()->_emitThisStep; }

    bool keepsWholeSteps() const { return getCounter()->_keepsWholeSteps; }
    void setKeepsWholeSteps(bool keepsWholeSteps) { _keepsWholeSteps = keepsWholeSteps; }

    // Called once per innermost step by nl.limit_update, before nl.output: emit
    // min(rowsAvailable, remaining) this step and charge it against the budget.
    void update(size_t rowsAvailable) {
        NLLimitState* counter = getCounter();
        counter->_emitThisStep = std::min(rowsAvailable, counter->_remaining);
        counter->_remaining -= counter->_emitThisStep;
    }

    // Makes this state stand for @param counter until unbind(). An nl.call binds the counter
    // it passes to the argument of the subroutine it runs: the subroutine's loops then read
    // the caller's budget as the caller's own ops spend it.
    void bind(NLLimitState* counter) { _boundCounter = counter->getCounter(); }
    void unbind() { _boundCounter = nullptr; }

private:
    size_t _remaining {0};
    size_t _emitThisStep {0};
    bool _keepsWholeSteps {false};
    NLLimitState* _boundCounter {nullptr};

    NLLimitState* getCounter() { return _boundCounter ? _boundCounter : this; }
    const NLLimitState* getCounter() const { return _boundCounter ? _boundCounter : this; }
};

// The rows a loop asks its source for, one step at a time. With no LIMIT in flight, or under
// one that keeps whole steps, that is a chunk. Under any other it is what the limit still
// needs, then twice the last request while the body leaves the budget unspent, up to a
// chunk: a filter behind the source costs a step per doubling, not a chunk per row kept.
class NLStepBudget {
public:
    NLStepBudget(const NLLimitState* limit, size_t chunkSize)
        : NLStepBudget(limit, chunkSize, limit && !limit->keepsWholeSteps())
    {
    }

    NLStepBudget(const NLLimitState* limit, size_t chunkSize, bool sizesSteps)
        : _limit(limit),
        _chunkSize(chunkSize),
        _sizesSteps(sizesSteps)
    {
    }

    bool isSpent() const { return _limit && _limit->getRemaining() == 0; }

    size_t nextStepRows() {
        if (!_sizesSteps) {
            return _chunkSize;
        }

        _lastRequest = std::min(_chunkSize, std::max(2 * _lastRequest, _limit->getRemaining()));

        return _lastRequest;
    }

private:
    const NLLimitState* _limit {nullptr};
    size_t _chunkSize {0};
    size_t _lastRequest {0};
    bool _sizesSteps {false};
};

// Runtime state of one SKIP: the remaining rows still to drop, and - for the
// current innermost step - how many of its rows to drop off the front
// (skipThisStep, the offset into the chunk) and how many survive (emitThisStep).
// nl.skip resets it, nl.skip_update is the sole mutator (called once per innermost
// step before the truncate), and nl.skip_truncate only reads it. The skip sibling
// of NLLimitState - but it never gates a loop, since every row past the dropped
// prefix must still be produced.
class NLSkipState {
public:
    void reset(size_t toSkip) {
        _remaining = toSkip;
        _skipThisStep = 0;
        _emitThisStep = 0;
    }

    size_t getSkipThisStep() const { return _skipThisStep; }
    size_t getEmitThisStep() const { return _emitThisStep; }

    // Called once per innermost step by nl.skip_update, before nl.skip_truncate:
    // drop min(rowsAvailable, remaining) rows off the front of this step, emit the
    // rest, and charge the dropped count against the budget.
    void update(size_t rowsAvailable) {
        _skipThisStep = std::min(rowsAvailable, _remaining);
        _remaining -= _skipThisStep;
        _emitThisStep = rowsAvailable - _skipThisStep;
    }

private:
    size_t _remaining {0};
    size_t _skipThisStep {0};
    size_t _emitThisStep {0};
};

}
