#include "CommitLoader.h"

#include "FilePageReader.h"
#include "DataPartLoader.h"
#include "GraphMetadataLoader.h"
#include "CommitJournalLoader.h"
#include "GraphDumpHelper.h"
#include "DumpResult.h"
#include "DumpConfig.h"

#include "datapart/DataPart.h"
#include "Graph.h"
#include "Path.h"
#include "dump/TombstonesLoader.h"
#include "properties/PropertyManager.h"
#include "versioning/Commit.h"
#include "versioning/CommitHash.h"
#include "versioning/CommitHistoryBuilder.h"
#include "versioning/VersionController.h"
#include "writers/MetadataBuilder.h"

#include "BioAssert.h"

using namespace db;

namespace {

void setEmbeddingDimensions(MetadataBuilder& metadata, const PropertyManager& properties) {
    for (const auto& [ptID, container] : properties) {
        const std::optional<size_t> dimension = properties.findEmbeddingDimension(ptID);
        if (dimension) {
            metadata.getOrSetEmbeddingDimension(ptID, *dimension);
        }
    }
}

}

DumpResult<void> CommitLoader::loadData(const fs::Path& commitDir,
                                        const fs::Path& partsDir,
                                        Graph* graph,
                                        Commit* commit) {
    Profile profile("CommitLoader::loadData");

    VersionController* controller = graph->_versionController.get();
    VersionController::DataPartMap& partMap = controller->getPartMap();
    commit->setCommitData(controller->createCommitData(commit->hash()));

    CommitHistoryBuilder historyBuilder {commit->_data->_history};

    auto& metadata = commit->_data->_metadata;
    bool holdsEmbeddingDimensions = false;

    // Loading metadata
    {
        Profile profile("CommitLoader::load <metadata>");

        auto res = GraphMetadataLoader::load(commitDir, metadata, holdsEmbeddingDimensions);

        if (!res) {
            return res.get_unexpected();
        }
    }

    // Reading journal
    {
        CommitJournal* journal = commit->_data->_history._journal.get();
        bioassert(journal, "invalid journal"); // Should be initialised in commit constructor

        const fs::Path journalFile = commitDir / "journal";

        auto readerRes = fs::FilePageReader::open(journalFile, DumpConfig::PAGE_SIZE);
        if (!readerRes) {
            return DumpError::result(DumpErrorType::CANNOT_OPEN_JOURNAL,
                                     readerRes.error());
        }

        CommitJournalLoader loader(readerRes.value());
        if (auto res = loader.load(*journal); !res) {
            return res.get_unexpected();
        }
    }

    // Reading tombstones
    {
        Tombstones& tombstones = commit->_data->_tombstones;

        const fs::Path tombstonesFile = commitDir / "tombstones";

        auto readerRes =
            fs::FilePageReader::open(tombstonesFile, DumpConfig::PAGE_SIZE);
        if (!readerRes) {
            return DumpError::result(DumpErrorType::CANNOT_OPEN_TOMBSTONES,
                                     readerRes.error());
        }

        TombstonesLoader loader(readerRes.value());
        if (auto res = loader.load(tombstones); !res) {
            return res.get_unexpected();
        }
    }

    // Load metadata
    {
        const fs::Path metadataFile = commitDir / "metadata";

        auto fileRes = fs::File::open(metadataFile);
        if (!fileRes) {
            return DumpError::result(DumpErrorType::CANNOT_OPEN_COMMIT_METADATA,
                                     fileRes.error());
        }

        fs::FileReader reader;
        reader.setFile(&fileRes.value());

        reader.read();
        if (reader.errorOccured()) {
            return DumpError::result(DumpErrorType::COULD_NOT_READ_COMMIT_METADATA,
                                     *reader.error());
        }

        fs::ByteBufferIterator it = reader.iterateBuffer();

        if (auto res = GraphDumpHelper::checkFileHeader(&it); !res) {
            return res.get_unexpected();
        }

        //Skip the metadata relating to the number of nodes and edges.
        it.advance(2*sizeof(uint64_t));

        const size_t numCommitDataParts = it.get<uint64_t>();
        const size_t numAllDataParts = it.get<uint64_t>();

        for (size_t i = 0; i < numAllDataParts; ++i) {
            const auto dataPartID = it.get<uint64_t>();
            const auto it = partMap.find(DataPartID(dataPartID));

            // If the datapart has already been read pass
            // the existing reference to it.
            if (it != partMap.end()) {
                historyBuilder.addDatapart(it->second);
                continue;
            }

            const fs::Path partDir = partsDir / std::to_string(dataPartID);

            auto res = DataPartLoader::load(DataPartID{dataPartID},
                                            partDir,
                                            metadata,
                                            commit->_data->allDataparts(),
                                            controller);

            if (!res) {
                return res.get_unexpected();
            }

            historyBuilder.addDatapart(res.value());
            partMap.emplace(dataPartID, res.value());
        }

        historyBuilder.setCommitDatapartCount(numCommitDataParts);
        reader.file().close();
    }

    // A dump older than EMBEDDING_DIMENSION_VERSION keeps no dimension, so the containers give
    // it. Where data parts disagree, the oldest part's stands and a merge refuses the others
    if (!holdsEmbeddingDimensions) {
        const std::unique_ptr<MetadataBuilder> metadataBuilder = MetadataBuilder::create(metadata, &metadata);

        for (const WeakArc<DataPart>& part : commit->_data->allDataparts()) {
            setEmbeddingDimensions(*metadataBuilder, part->nodeProperties());
            setEmbeddingDimensions(*metadataBuilder, part->edgeProperties());
        }
    }

    commit->_data->countStaleProperties(nullptr);

    return  {};
}

DumpResult<std::unique_ptr<Commit>> CommitLoader::load(Graph* graph,
                                                       CommitHash hash,
                                                       const fs::Path& commitDir,
                                                       const Commit* prevCommit) {
    Profile profile("CommitLoader::load");

    auto commit = std::make_unique<Commit>(graph->_versionController.get(),
                                           hash,
                                           prevCommit);

    const fs::Path metadataFile = commitDir / "metadata";

    auto fileRes = fs::File::open(metadataFile);
    if (!fileRes) {
        return DumpError::result(DumpErrorType::CANNOT_OPEN_COMMIT_METADATA,
                                 fileRes.error());
    }

    fs::FileReader reader;
    reader.setFile(&fileRes.value());

    reader.read();
    if (reader.errorOccured()) {
        return DumpError::result(DumpErrorType::COULD_NOT_READ_COMMIT_METADATA,
                                 *reader.error());
    }

    fs::ByteBufferIterator it = reader.iterateBuffer();

    if (auto res = GraphDumpHelper::checkFileHeader(&it); !res) {
        return res.get_unexpected();
    }
    const size_t numNodes = it.get<uint64_t>();
    const size_t numEdges = it.get<uint64_t>();
    const size_t numDataParts = it.get<uint64_t>();

    commit->_numDataParts = numDataParts;
    commit->_numEdges = numEdges;
    commit->_numNodes = numNodes;

    return std::move(commit);
}
