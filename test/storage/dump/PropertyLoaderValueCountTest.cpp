#include <stdint.h>
#include <span>
#include <vector>

#include "TuringTest.h"

#include "dump/DumpConfig.h"
#include "dump/GraphDumpHelper.h"
#include "dump/PropertyContainerLoader.h"
#include "FilePageReader.h"
#include "FilePageWriter.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr uint64_t HUGE_DIMENSION = uint64_t {1} << 60;

struct DumpPage {
    uint64_t _count {0};
    size_t _byteCount {0};
};

void writePropertyDump(const fs::Path& path,
                       ValueType valueType,
                       std::span<const uint64_t> metadata,
                       std::span<const DumpPage> pages) {
    auto writer = fs::FilePageWriter::open(path);
    ASSERT_TRUE(writer);
    fs::FilePageWriter& pageWriter = writer.value();

    GraphDumpHelper::writeFileHeader(pageWriter);
    pageWriter.writeToCurrentPage(valueType);
    for (const uint64_t field : metadata) {
        pageWriter.writeToCurrentPage(field);
    }

    for (const DumpPage& page : pages) {
        pageWriter.nextPage();
        pageWriter.writeToCurrentPage(page._count);

        const std::vector<uint8_t> payload(page._byteCount, 0);
        pageWriter.writeToCurrentPage(std::span<const uint8_t> {payload});
    }

    pageWriter.finish();
}

template <typename Loader>
bool loads(const fs::Path& path) {
    auto reader = fs::FilePageReader::open(path, DumpConfig::PAGE_SIZE);
    if (!reader) {
        return false;
    }

    Loader loader(reader.value());
    return loader.load().has_value();
}

}

class PropertyLoaderValueCountTest : public TuringTest {
};

TEST_F(PropertyLoaderValueCountTest, embeddingFloatPagesBeyondFile) {
    const fs::Path path = fs::Path(_outDir.c_str()) / "embeddings";

    const uint64_t floatPageCount = GraphDumpHelper::getPageCountForItems(HUGE_DIMENSION, GraphDumpHelper::getCountPerPage<float>());

    // propCount, dimension, idPageCount, floatPageCount, nullCount, nullPageCount
    const std::vector<uint64_t> metadata {1, HUGE_DIMENSION, 1, floatPageCount, 0, 0};
    const std::vector<DumpPage> pages {{1, sizeof(EntityID)}};
    ASSERT_NO_FATAL_FAILURE(writePropertyDump(path, ValueType::Embedding, metadata, pages));

    EXPECT_FALSE(loads<EmbeddingPropertyContainerLoader>(path));
}

TEST_F(PropertyLoaderValueCountTest, embeddingWithoutValuesLoadsAnyDimension) {
    const fs::Path path = fs::Path(_outDir.c_str()) / "embeddings";

    const std::vector<uint64_t> metadata {0, HUGE_DIMENSION, 0, 0, 0, 0};
    ASSERT_NO_FATAL_FAILURE(writePropertyDump(path, ValueType::Embedding, metadata, {}));

    EXPECT_TRUE(loads<EmbeddingPropertyContainerLoader>(path));
}

TEST_F(PropertyLoaderValueCountTest, stringCountShortOfPropCount) {
    const fs::Path path = fs::Path(_outDir.c_str()) / "strings";

    // propCount, idPageCount, bucketPageCount, limitsPageCount, nullCount, nullPageCount
    const std::vector<uint64_t> metadata {1, 1, 0, 0, 0, 0};
    const std::vector<DumpPage> pages {{1, sizeof(EntityID)}};
    ASSERT_NO_FATAL_FAILURE(writePropertyDump(path, ValueType::String, metadata, pages));

    EXPECT_FALSE(loads<StringPropertyContainerLoader>(path));
}
