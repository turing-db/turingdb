#pragma once

#include "ArcManager.h"
#include "versioning/CommitHash.h"
#include "versioning/CommitHistory.h"
#include "versioning/CommitStatistics.h"
#include "metadata/EdgeBranchingCache.h"
#include "metadata/GraphMetadata.h"
#include "versioning/PropertyCounts.h"
#include "versioning/Tombstones.h"

namespace db {

class DataPart;
class CommitBuilder;
class CommitLoader;
class GraphLoader;
class VersionController;
class Change;
class ChangeRebaser;

class CommitData {
public:
    explicit CommitData(CommitHash hash)
        : _hash(hash)
    {
    }

    ~CommitData() = default;

    CommitData(const CommitData&) = delete;
    CommitData(CommitData&&) = delete;
    CommitData& operator=(const CommitData&) = delete;
    CommitData& operator=(CommitData&&) = delete;

    [[nodiscard]] DataPartSpan allDataparts() const { return _history.allDataparts(); }
    [[nodiscard]] DataPartSpan commitDataparts() const { return _history.commitDataparts(); }
    [[nodiscard]] const GraphMetadata& metadata() const { return _metadata; }
    [[nodiscard]] GraphMetadata& metadata() { return _metadata; }
    [[nodiscard]] const CommitHistory& history() const { return _history; }
    [[nodiscard]] CommitHistory& history() { return _history; }
    [[nodiscard]] CommitHash hash() const { return _hash; }
    [[nodiscard]] const Tombstones& tombstones() const { return _tombstones; }
    [[nodiscard]] const PropertyCounts& staleNodeProperties() const { return _staleNodeProperties; }
    [[nodiscard]] const PropertyCounts& staleEdgeProperties() const { return _staleEdgeProperties; }
    [[nodiscard]] EdgeBranchingCache& branchingCache() const { return _branchingCache; }
    [[nodiscard]] CommitStatistics& statistics() const { return _statistics; }
    std::span<const WeakArc<Index>> indexes() const { return _history.validIndexes(); }

private:
    friend CommitBuilder;
    friend CommitLoader;
    friend GraphLoader;
    friend VersionController;
    friend Change;
    friend Commit;
    friend ChangeRebaser;

    CommitHash _hash;
    CommitHistory _history;
    GraphMetadata _metadata;
    Tombstones _tombstones;

    // The property entries of the parts that no longer count: overwritten by a newer part,
    // or held by a deleted node or edge
    PropertyCounts _staleNodeProperties;
    PropertyCounts _staleEdgeProperties;

    mutable EdgeBranchingCache _branchingCache;
    mutable CommitStatistics _statistics;

    void forgetStatistics();
    void countStaleProperties(const CommitData* parent);
};

}

