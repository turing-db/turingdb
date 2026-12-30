#pragma once

namespace db {

// A holder freed when its loop exits, and the release of its type: the release() of any class
// that empties it, frees what it keeps for its next fill, and leaves it to fill again from empty
class NLHolderRelease {
public:
    template <typename Holder>
    explicit NLHolderRelease(Holder* holder)
        : _holder(holder),
        _release(&releaseHolder<Holder>)
    {
    }

    void run() const { _release(_holder); }

    // The holder, when it is a Holder
    template <typename Holder>
    Holder* getIf() const {
        return _release == &releaseHolder<Holder> ? static_cast<Holder*>(_holder) : nullptr;
    }

private:
    void* _holder {nullptr};
    void (*_release)(void*) {nullptr};

    template <typename Holder>
    static void releaseHolder(void* holder) {
        static_cast<Holder*>(holder)->release();
    }
};

}
