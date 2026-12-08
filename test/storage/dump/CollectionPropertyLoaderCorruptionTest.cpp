#include <stdint.h>
#include <string.h>
#include <unistd.h>
#include <algorithm>
#include <limits>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "TuringTest.h"

#include "CellTag.h"
#include "dump/DumpConfig.h"
#include "dump/GraphDumpHelper.h"
#include "dump/PropertyContainerLoader.h"
#include "FilePageReader.h"
#include "FilePageWriter.h"

using namespace db;
using namespace turing::test;

namespace {

constexpr uint64_t HUGE_ENTITY_COUNT = uint64_t {1} << 59;
constexpr uint64_t HUGE_BYTE_COUNT = uint64_t {1} << 60;
constexpr uint64_t WRAPPING_SIZE = std::numeric_limits<uint64_t>::max() - 2;
constexpr uint64_t WRAPPING_FLOAT_COUNT = (uint64_t {1} << 62) + 2;
constexpr uint64_t WRAPPING_ID_COUNT = (uint64_t {1} << 61) + 1;

struct ListCodec {
    using Loader = ListPropertyContainerLoader;
    using Type = types::List;
    static constexpr ValueType VALUE_TYPE = ValueType::List;
    static constexpr ValueType OTHER_VALUE_TYPE = ValueType::Map;
    static constexpr CellTag SAME_KIND_TAG = CellTag::ListView;
    static constexpr CellTag OTHER_KIND_TAG = CellTag::MapView;
};

struct MapCodec {
    using Loader = MapPropertyContainerLoader;
    using Type = types::Map;
    static constexpr ValueType VALUE_TYPE = ValueType::Map;
    static constexpr ValueType OTHER_VALUE_TYPE = ValueType::List;
    static constexpr CellTag SAME_KIND_TAG = CellTag::MapView;
    static constexpr CellTag OTHER_KIND_TAG = CellTag::ListView;
};

using Bytes = std::vector<std::byte>;

void appendBytes(Bytes& out, const void* data, size_t size) {
    const size_t offset = out.size();
    out.resize(offset + size);
    memcpy(out.data() + offset, data, size);
}

template <typename T>
void appendValue(Bytes& out, const T& value) {
    appendBytes(out, &value, sizeof(T));
}

template <typename Codec>
void appendKey(Bytes& out, std::string_view key) {
    if constexpr (Codec::VALUE_TYPE == ValueType::Map) {
        appendValue<uint64_t>(out, key.size());
        appendBytes(out, key.data(), key.size());
    }
}

void appendIntCell(Bytes& out, int64_t value) {
    appendValue(out, CellTag::Int);
    appendValue(out, value);
}

void appendStringCell(Bytes& out, uint64_t sizeField, std::string_view payload) {
    appendValue(out, CellTag::String);
    appendValue(out, sizeField);
    appendBytes(out, payload.data(), payload.size());
}

// [1, 'ab'] for a list, {a: 1, b: 'ab'} for a map
template <typename Codec>
void encodeValidRecord(Bytes& out) {
    appendValue<uint64_t>(out, 2);
    appendKey<Codec>(out, "a");
    appendIntCell(out, 1);
    appendKey<Codec>(out, "b");
    appendStringCell(out, 2, "ab");
}

template <typename Codec>
void beginSingleEntryRecord(Bytes& out) {
    appendValue<uint64_t>(out, 1);
    appendKey<Codec>(out, "a");
}

struct CollectionDump {
    ValueType _valueType {ValueType::List};
    uint64_t _propCount {0};
    uint64_t _totalBytes {0};
    uint64_t _idPageCount {0};
    uint64_t _bytePageCount {0};
    uint64_t _nullCount {0};
    uint64_t _nullPageCount {0};
    std::vector<EntityID> _ids;
    Bytes _stream;
    std::vector<EntityID> _nullIds;
};

constexpr size_t BYTES_PER_PAGE = DumpConfig::PAGE_SIZE - sizeof(uint64_t);
constexpr size_t IDS_PER_PAGE = GraphDumpHelper::getCountPerPage<EntityID>();

void appendRecord(CollectionDump& dump, EntityID id, const Bytes& record) {
    dump._ids.push_back(id);
    appendValue<uint64_t>(dump._stream, record.size());
    dump._stream.insert(dump._stream.end(), record.begin(), record.end());
}

template <typename Codec>
void setConsistentHeader(CollectionDump& dump) {
    dump._valueType = Codec::VALUE_TYPE;
    dump._propCount = dump._ids.size();
    dump._totalBytes = dump._stream.size();
    dump._idPageCount = GraphDumpHelper::getPageCountForItems(dump._ids.size(), IDS_PER_PAGE);
    dump._bytePageCount = GraphDumpHelper::getPageCountForItems(dump._stream.size(), BYTES_PER_PAGE);
    dump._nullCount = dump._nullIds.size();
    dump._nullPageCount = GraphDumpHelper::getPageCountForItems(dump._nullIds.size(), IDS_PER_PAGE);
}

// Ids 3 and 5 hold a valid record and the given one, id 7 is null
template <typename Codec>
void makeDump(CollectionDump& dump, const Bytes& secondRecord) {
    Bytes validRecord;
    encodeValidRecord<Codec>(validRecord);

    appendRecord(dump, EntityID {3}, validRecord);
    appendRecord(dump, EntityID {5}, secondRecord);
    dump._nullIds.push_back(EntityID {7});

    setConsistentHeader<Codec>(dump);
}

template <typename Codec>
void makeValidDump(CollectionDump& dump) {
    Bytes validRecord;
    encodeValidRecord<Codec>(validRecord);
    makeDump<Codec>(dump, validRecord);
}

void writePages(fs::FilePageWriter& writer, const uint8_t* data, size_t byteCount, size_t stride, size_t countPerPage) {
    const size_t itemCount = byteCount / stride;
    const size_t pageCount = GraphDumpHelper::getPageCountForItems(itemCount, countPerPage);

    size_t offset = 0;
    for (size_t page = 0; page < pageCount; page++) {
        const uint64_t countInPage = std::min(countPerPage, itemCount - offset);

        writer.nextPage();
        writer.writeToCurrentPage(countInPage);
        writer.writeToCurrentPage(std::span<const uint8_t> {data + offset * stride, countInPage * stride});

        offset += countInPage;
    }
}

void writeDump(const fs::Path& path, const CollectionDump& dump) {
    auto writer = fs::FilePageWriter::open(path);
    ASSERT_TRUE(writer);
    fs::FilePageWriter& pageWriter = writer.value();

    GraphDumpHelper::writeFileHeader(pageWriter);
    pageWriter.writeToCurrentPage(dump._valueType);
    pageWriter.writeToCurrentPage(dump._propCount);
    pageWriter.writeToCurrentPage(dump._totalBytes);
    pageWriter.writeToCurrentPage(dump._idPageCount);
    pageWriter.writeToCurrentPage(dump._bytePageCount);
    pageWriter.writeToCurrentPage(dump._nullCount);
    pageWriter.writeToCurrentPage(dump._nullPageCount);

    writePages(pageWriter,
               reinterpret_cast<const uint8_t*>(dump._ids.data()),
               dump._ids.size() * sizeof(EntityID),
               sizeof(EntityID),
               IDS_PER_PAGE);

    writePages(pageWriter,
               reinterpret_cast<const uint8_t*>(dump._stream.data()),
               dump._stream.size(),
               1,
               BYTES_PER_PAGE);

    writePages(pageWriter,
               reinterpret_cast<const uint8_t*>(dump._nullIds.data()),
               dump._nullIds.size() * sizeof(EntityID),
               sizeof(EntityID),
               IDS_PER_PAGE);

    pageWriter.finish();
    ASSERT_FALSE(pageWriter.errorOccured());
}

template <typename Codec>
void expectCouldNotReadProps(const fs::Path& path) {
    auto reader = fs::FilePageReader::open(path, DumpConfig::PAGE_SIZE);
    ASSERT_TRUE(reader);

    typename Codec::Loader loader(reader.value());
    const auto result = loader.load();

    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error().getType(), DumpErrorType::COULD_NOT_READ_PROPS);
}

template <typename Codec>
void expectDumpRejected(const fs::Path& path, const CollectionDump& dump) {
    ASSERT_NO_FATAL_FAILURE(writeDump(path, dump));
    expectCouldNotReadProps<Codec>(path);
}

template <typename Codec>
void expectRecordRejected(const fs::Path& path, const Bytes& record) {
    CollectionDump dump;
    makeDump<Codec>(dump, record);
    expectDumpRejected<Codec>(path, dump);
}

template <typename Codec>
void checkValidDumpLoads(const fs::Path& path) {
    CollectionDump dump;
    makeValidDump<Codec>(dump);
    ASSERT_NO_FATAL_FAILURE(writeDump(path, dump));

    auto reader = fs::FilePageReader::open(path, DumpConfig::PAGE_SIZE);
    ASSERT_TRUE(reader);

    typename Codec::Loader loader(reader.value());
    const auto result = loader.load();
    ASSERT_TRUE(result.has_value());

    const auto& loaded = result.value()->template cast<typename Codec::Type>();
    ASSERT_EQ(loaded.size(), 2);
    EXPECT_EQ(loaded.get(EntityID {3}).size(), 2);
    EXPECT_EQ(loaded.get(EntityID {5}).size(), 2);
    ASSERT_EQ(loaded.nullIds().size(), 1);
    EXPECT_EQ(loaded.nullIds()[0], EntityID {7});
}

template <typename Codec>
void checkMultiPageDumpLoads(const fs::Path& path) {
    constexpr size_t RECORD_COUNT = IDS_PER_PAGE + 10;
    const std::string longString(16, 'x');

    CollectionDump dump;
    for (size_t i = 0; i < RECORD_COUNT; i++) {
        Bytes record;
        appendValue<uint64_t>(record, 2);
        appendKey<Codec>(record, "a");
        appendIntCell(record, static_cast<int64_t>(i));
        appendKey<Codec>(record, "b");
        appendStringCell(record, longString.size(), longString);

        appendRecord(dump, EntityID {i}, record);
        dump._nullIds.push_back(EntityID {RECORD_COUNT + i});
    }

    setConsistentHeader<Codec>(dump);
    ASSERT_GT(dump._idPageCount, 1);
    ASSERT_GT(dump._bytePageCount, 1);
    ASSERT_GT(dump._nullPageCount, 1);

    ASSERT_NO_FATAL_FAILURE(writeDump(path, dump));

    auto reader = fs::FilePageReader::open(path, DumpConfig::PAGE_SIZE);
    ASSERT_TRUE(reader);

    typename Codec::Loader loader(reader.value());
    const auto result = loader.load();
    ASSERT_TRUE(result.has_value());

    const auto& loaded = result.value()->template cast<typename Codec::Type>();
    EXPECT_EQ(loaded.size(), RECORD_COUNT);
    EXPECT_EQ(loaded.nullIds().size(), RECORD_COUNT);
    EXPECT_EQ(loaded.get(EntityID {RECORD_COUNT - 1}).size(), 2);
}

template <typename Codec>
void checkEmptyDumpLoads(const fs::Path& path) {
    CollectionDump dump;
    setConsistentHeader<Codec>(dump);
    ASSERT_NO_FATAL_FAILURE(writeDump(path, dump));

    auto reader = fs::FilePageReader::open(path, DumpConfig::PAGE_SIZE);
    ASSERT_TRUE(reader);

    typename Codec::Loader loader(reader.value());
    const auto result = loader.load();
    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(result.value()->size(), 0);
}

template <typename Codec>
void checkPropCountHuge(const fs::Path& path) {
    CollectionDump dump;
    makeValidDump<Codec>(dump);
    dump._propCount = HUGE_ENTITY_COUNT;
    expectDumpRejected<Codec>(path, dump);
}

template <typename Codec>
void checkPropCountBeyondPages(const fs::Path& path) {
    CollectionDump dump;
    makeValidDump<Codec>(dump);
    dump._propCount = dump._ids.size() + 5;
    expectDumpRejected<Codec>(path, dump);
}

template <typename Codec>
void checkTotalBytesHuge(const fs::Path& path) {
    CollectionDump dump;
    makeValidDump<Codec>(dump);
    dump._totalBytes = HUGE_BYTE_COUNT;
    expectDumpRejected<Codec>(path, dump);
}

template <typename Codec>
void checkTotalBytesBeyondPages(const fs::Path& path) {
    CollectionDump dump;
    makeValidDump<Codec>(dump);
    dump._totalBytes = dump._stream.size() + 16;
    expectDumpRejected<Codec>(path, dump);
}

template <typename Codec>
void checkNullCountHuge(const fs::Path& path) {
    CollectionDump dump;
    makeValidDump<Codec>(dump);
    dump._nullCount = HUGE_ENTITY_COUNT;
    expectDumpRejected<Codec>(path, dump);
}

template <typename Codec>
void checkNullCountBeyondPages(const fs::Path& path) {
    CollectionDump dump;
    makeValidDump<Codec>(dump);
    dump._nullCount = dump._nullIds.size() + 5;
    expectDumpRejected<Codec>(path, dump);
}

template <typename Codec>
void checkPageCountsBeyondFile(const fs::Path& directory) {
    {
        CollectionDump dump;
        makeValidDump<Codec>(dump);
        dump._nullPageCount = dump._nullPageCount + 3;
        expectDumpRejected<Codec>(directory / "nullPages", dump);
    }

    {
        CollectionDump dump;
        makeValidDump<Codec>(dump);
        dump._idPageCount = HUGE_ENTITY_COUNT;
        expectDumpRejected<Codec>(directory / "idPages", dump);
    }

    {
        CollectionDump dump;
        makeValidDump<Codec>(dump);
        dump._bytePageCount = 0;
        expectDumpRejected<Codec>(directory / "bytePages", dump);
    }
}

template <typename Codec>
void checkWrongValueType(const fs::Path& directory) {
    for (const ValueType wrongType : {Codec::OTHER_VALUE_TYPE, ValueType::Int64, ValueType::String}) {
        SCOPED_TRACE(static_cast<int>(wrongType));

        CollectionDump dump;
        makeValidDump<Codec>(dump);
        dump._valueType = wrongType;
        expectDumpRejected<Codec>(directory / std::to_string(static_cast<int>(wrongType)), dump);
    }
}

template <typename Codec>
void checkRecordLengthBeyondStream(const fs::Path& path) {
    CollectionDump dump;
    makeValidDump<Codec>(dump);

    const uint64_t lengthBeyondStream = dump._stream.size();
    memcpy(dump._stream.data(), &lengthBeyondStream, sizeof(uint64_t));
    expectDumpRejected<Codec>(path, dump);
}

// The second record's length is near 2^64, so recordOffset + length wraps below the stream size
template <typename Codec>
void checkRecordLengthWrapping(const fs::Path& path) {
    CollectionDump dump;
    makeValidDump<Codec>(dump);

    Bytes validRecord;
    encodeValidRecord<Codec>(validRecord);
    const size_t secondLengthOffset = sizeof(uint64_t) + validRecord.size();

    memcpy(dump._stream.data() + secondLengthOffset, &WRAPPING_SIZE, sizeof(uint64_t));
    expectDumpRejected<Codec>(path, dump);
}

template <typename Codec>
void checkRecordTruncatedAtEveryOffset(const fs::Path& directory) {
    Bytes validRecord;
    encodeValidRecord<Codec>(validRecord);

    for (size_t cut = 0; cut < validRecord.size(); cut++) {
        SCOPED_TRACE(cut);

        const Bytes truncated(validRecord.begin(), validRecord.begin() + cut);
        expectRecordRejected<Codec>(directory / std::to_string(cut), truncated);
    }
}

template <typename Codec>
void checkFileTruncated(const fs::Path& directory) {
    const std::vector<size_t> cuts {
        DumpConfig::PAGE_SIZE / 2,
        DumpConfig::PAGE_SIZE,
        DumpConfig::PAGE_SIZE + 12,
        2 * DumpConfig::PAGE_SIZE + 40,
        3 * DumpConfig::PAGE_SIZE + 4,
    };

    for (const size_t cut : cuts) {
        SCOPED_TRACE(cut);

        const fs::Path path = directory / std::to_string(cut);
        CollectionDump dump;
        makeValidDump<Codec>(dump);
        ASSERT_NO_FATAL_FAILURE(writeDump(path, dump));
        ASSERT_EQ(::truncate(path.c_str(), static_cast<off_t>(cut)), 0);

        expectCouldNotReadProps<Codec>(path);
    }
}

template <typename Codec>
void checkTopLevelCountHuge(const fs::Path& path) {
    Bytes record;
    appendValue<uint64_t>(record, HUGE_BYTE_COUNT);
    appendKey<Codec>(record, "a");
    appendIntCell(record, 1);
    expectRecordRejected<Codec>(path, record);
}

template <typename Codec>
void checkNestedSameKindCountHuge(const fs::Path& path) {
    Bytes record;
    beginSingleEntryRecord<Codec>(record);
    appendValue(record, Codec::SAME_KIND_TAG);
    appendValue<uint64_t>(record, HUGE_BYTE_COUNT);
    expectRecordRejected<Codec>(path, record);
}

template <typename Codec>
void checkNestedOtherKindCountHuge(const fs::Path& path) {
    Bytes record;
    beginSingleEntryRecord<Codec>(record);
    appendValue(record, Codec::OTHER_KIND_TAG);
    appendValue<uint64_t>(record, sizeof(uint64_t));
    appendValue<uint64_t>(record, HUGE_BYTE_COUNT);
    expectRecordRejected<Codec>(path, record);
}

template <typename Codec>
void checkNestedOtherKindLengthWrapping(const fs::Path& path) {
    Bytes record;
    beginSingleEntryRecord<Codec>(record);
    appendValue(record, Codec::OTHER_KIND_TAG);
    appendValue<uint64_t>(record, WRAPPING_SIZE);
    appendValue<uint64_t>(record, 0);
    expectRecordRejected<Codec>(path, record);
}

template <typename Codec>
void checkNestedOtherKindTruncated(const fs::Path& path) {
    Bytes record;
    beginSingleEntryRecord<Codec>(record);
    appendValue(record, Codec::OTHER_KIND_TAG);
    appendValue<uint64_t>(record, sizeof(uint64_t));
    appendValue<uint64_t>(record, 1);
    expectRecordRejected<Codec>(path, record);
}

template <typename Codec>
void checkStringSizeBeyondRecord(const fs::Path& directory) {
    for (const uint64_t sizeField : {uint64_t {3}, uint64_t {1} << 40, WRAPPING_SIZE}) {
        SCOPED_TRACE(sizeField);

        Bytes record;
        beginSingleEntryRecord<Codec>(record);
        appendStringCell(record, sizeField, "ab");
        expectRecordRejected<Codec>(directory / std::to_string(sizeField), record);
    }
}

// count * sizeof(float) wraps to 8, the size of the two floats that follow
template <typename Codec>
void checkEmbeddingCountWrapping(const fs::Path& path) {
    Bytes record;
    beginSingleEntryRecord<Codec>(record);
    appendValue(record, CellTag::Embedding);
    appendValue<uint64_t>(record, WRAPPING_FLOAT_COUNT);
    appendValue<float>(record, 1.0f);
    appendValue<float>(record, 2.0f);
    expectRecordRejected<Codec>(path, record);
}

template <typename Codec>
void checkUnknownCellTag(const fs::Path& path) {
    Bytes record;
    beginSingleEntryRecord<Codec>(record);
    appendValue(record, CellTag::INVALID);
    expectRecordRejected<Codec>(path, record);
}

template <typename Codec>
void checkKeyOrElementMissing(const fs::Path& path) {
    Bytes record;
    appendValue<uint64_t>(record, 3);
    appendKey<Codec>(record, "a");
    appendIntCell(record, 1);
    expectRecordRejected<Codec>(path, record);
}

// count * sizeof(uint64_t) wraps to 8, the size of the one id that follows
template <typename Codec>
void checkPathCountWrapping(const fs::Path& path) {
    Bytes record;
    beginSingleEntryRecord<Codec>(record);
    appendValue(record, CellTag::Path);
    appendValue<uint64_t>(record, WRAPPING_ID_COUNT);
    appendValue<uint64_t>(record, 1);
    expectRecordRejected<Codec>(path, record);
}

template <typename Codec>
void checkInvalidBool(const fs::Path& path) {
    Bytes record;
    beginSingleEntryRecord<Codec>(record);
    appendValue(record, CellTag::Bool);
    appendValue<uint8_t>(record, 2);
    expectRecordRejected<Codec>(path, record);
}

template <typename Codec>
void checkTrailingBytesInRecord(const fs::Path& path) {
    Bytes record;
    encodeValidRecord<Codec>(record);
    appendValue<uint8_t>(record, 0);
    expectRecordRejected<Codec>(path, record);
}

template <typename Codec>
void checkTrailingBytesInNested(const fs::Path& path) {
    Bytes record;
    beginSingleEntryRecord<Codec>(record);
    appendValue(record, Codec::OTHER_KIND_TAG);
    appendValue<uint64_t>(record, sizeof(uint64_t) + 1);
    appendValue<uint64_t>(record, 0);
    appendValue<uint8_t>(record, 0);
    expectRecordRejected<Codec>(path, record);
}

template <typename Codec>
void checkTrailingBytesInStream(const fs::Path& path) {
    CollectionDump dump;
    makeValidDump<Codec>(dump);
    appendValue<uint64_t>(dump._stream, 0);
    setConsistentHeader<Codec>(dump);
    expectDumpRejected<Codec>(path, dump);
}

template <typename Codec, typename OtherCodec>
void checkNestedOtherKindTruncatedAtEveryOffset(const fs::Path& directory) {
    Bytes nested;
    encodeValidRecord<OtherCodec>(nested);

    for (size_t cut = 0; cut < nested.size(); cut++) {
        SCOPED_TRACE(cut);

        Bytes record;
        beginSingleEntryRecord<Codec>(record);
        appendValue(record, Codec::OTHER_KIND_TAG);
        appendValue<uint64_t>(record, cut);
        appendBytes(record, nested.data(), cut);
        expectRecordRejected<Codec>(directory / std::to_string(cut), record);
    }
}

// Every cell of the smallest size its tag allows, so a bound on a count cannot be set too high
template <typename Codec>
void checkSmallestEntriesLoad(const fs::Path& path) {
    constexpr uint64_t ENTRY_COUNT = 8;

    Bytes record;
    appendValue<uint64_t>(record, ENTRY_COUNT);

    for (const std::string_view key : {"", "b", "c"}) {
        appendKey<Codec>(record, key);
        appendValue(record, CellTag::Null);
    }

    appendKey<Codec>(record, "d");
    appendStringCell(record, 0, "");

    appendKey<Codec>(record, "e");
    appendValue(record, Codec::SAME_KIND_TAG);
    appendValue<uint64_t>(record, 0);

    appendKey<Codec>(record, "f");
    appendValue(record, Codec::OTHER_KIND_TAG);
    appendValue<uint64_t>(record, sizeof(uint64_t));
    appendValue<uint64_t>(record, 0);

    appendKey<Codec>(record, "g");
    appendValue(record, CellTag::Embedding);
    appendValue<uint64_t>(record, 0);

    appendKey<Codec>(record, "h");
    appendValue(record, CellTag::Path);
    appendValue<uint64_t>(record, 0);

    CollectionDump dump;
    appendRecord(dump, EntityID {3}, record);
    setConsistentHeader<Codec>(dump);
    ASSERT_NO_FATAL_FAILURE(writeDump(path, dump));

    auto reader = fs::FilePageReader::open(path, DumpConfig::PAGE_SIZE);
    ASSERT_TRUE(reader);

    typename Codec::Loader loader(reader.value());
    const auto result = loader.load();
    ASSERT_TRUE(result.has_value());

    const auto& loaded = result.value()->template cast<typename Codec::Type>();
    ASSERT_EQ(loaded.size(), 1);
    EXPECT_EQ(loaded.get(EntityID {3}).size(), ENTRY_COUNT);
}

}

class CollectionPropertyLoaderCorruptionTest : public TuringTest {
protected:
    fs::Path path(std::string_view name) const {
        return fs::Path(_outDir.c_str()) / name;
    }

    fs::Path directory() const {
        return fs::Path(_outDir.c_str());
    }
};

TEST_F(CollectionPropertyLoaderCorruptionTest, listValidDumpLoads) {
    checkValidDumpLoads<ListCodec>(path("lists"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, mapValidDumpLoads) {
    checkValidDumpLoads<MapCodec>(path("maps"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, listMultiPageDumpLoads) {
    checkMultiPageDumpLoads<ListCodec>(path("lists"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, mapMultiPageDumpLoads) {
    checkMultiPageDumpLoads<MapCodec>(path("maps"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, listEmptyDumpLoads) {
    checkEmptyDumpLoads<ListCodec>(path("lists"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, mapEmptyDumpLoads) {
    checkEmptyDumpLoads<MapCodec>(path("maps"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, listPropCountHuge) {
    checkPropCountHuge<ListCodec>(path("lists"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, mapPropCountHuge) {
    checkPropCountHuge<MapCodec>(path("maps"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, listPropCountBeyondPages) {
    checkPropCountBeyondPages<ListCodec>(path("lists"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, mapPropCountBeyondPages) {
    checkPropCountBeyondPages<MapCodec>(path("maps"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, listTotalBytesHuge) {
    checkTotalBytesHuge<ListCodec>(path("lists"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, mapTotalBytesHuge) {
    checkTotalBytesHuge<MapCodec>(path("maps"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, listTotalBytesBeyondPages) {
    checkTotalBytesBeyondPages<ListCodec>(path("lists"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, mapTotalBytesBeyondPages) {
    checkTotalBytesBeyondPages<MapCodec>(path("maps"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, listNullCountHuge) {
    checkNullCountHuge<ListCodec>(path("lists"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, mapNullCountHuge) {
    checkNullCountHuge<MapCodec>(path("maps"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, listNullCountBeyondPages) {
    checkNullCountBeyondPages<ListCodec>(path("lists"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, mapNullCountBeyondPages) {
    checkNullCountBeyondPages<MapCodec>(path("maps"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, listPageCountsBeyondFile) {
    checkPageCountsBeyondFile<ListCodec>(directory());
}

TEST_F(CollectionPropertyLoaderCorruptionTest, mapPageCountsBeyondFile) {
    checkPageCountsBeyondFile<MapCodec>(directory());
}

TEST_F(CollectionPropertyLoaderCorruptionTest, listWrongValueType) {
    checkWrongValueType<ListCodec>(directory());
}

TEST_F(CollectionPropertyLoaderCorruptionTest, mapWrongValueType) {
    checkWrongValueType<MapCodec>(directory());
}

TEST_F(CollectionPropertyLoaderCorruptionTest, listRecordLengthBeyondStream) {
    checkRecordLengthBeyondStream<ListCodec>(path("lists"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, mapRecordLengthBeyondStream) {
    checkRecordLengthBeyondStream<MapCodec>(path("maps"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, listRecordLengthWrapping) {
    checkRecordLengthWrapping<ListCodec>(path("lists"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, mapRecordLengthWrapping) {
    checkRecordLengthWrapping<MapCodec>(path("maps"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, listRecordTruncatedAtEveryOffset) {
    checkRecordTruncatedAtEveryOffset<ListCodec>(directory());
}

TEST_F(CollectionPropertyLoaderCorruptionTest, mapRecordTruncatedAtEveryOffset) {
    checkRecordTruncatedAtEveryOffset<MapCodec>(directory());
}

TEST_F(CollectionPropertyLoaderCorruptionTest, listFileTruncated) {
    checkFileTruncated<ListCodec>(directory());
}

TEST_F(CollectionPropertyLoaderCorruptionTest, mapFileTruncated) {
    checkFileTruncated<MapCodec>(directory());
}

TEST_F(CollectionPropertyLoaderCorruptionTest, listTopLevelCountHuge) {
    checkTopLevelCountHuge<ListCodec>(path("lists"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, mapTopLevelCountHuge) {
    checkTopLevelCountHuge<MapCodec>(path("maps"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, listNestedListCountHuge) {
    checkNestedSameKindCountHuge<ListCodec>(path("lists"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, mapNestedMapCountHuge) {
    checkNestedSameKindCountHuge<MapCodec>(path("maps"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, listNestedMapCountHuge) {
    checkNestedOtherKindCountHuge<ListCodec>(path("lists"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, mapNestedListCountHuge) {
    checkNestedOtherKindCountHuge<MapCodec>(path("maps"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, listNestedMapLengthWrapping) {
    checkNestedOtherKindLengthWrapping<ListCodec>(path("lists"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, mapNestedListLengthWrapping) {
    checkNestedOtherKindLengthWrapping<MapCodec>(path("maps"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, listNestedMapTruncated) {
    checkNestedOtherKindTruncated<ListCodec>(path("lists"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, mapNestedListTruncated) {
    checkNestedOtherKindTruncated<MapCodec>(path("maps"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, listStringSizeBeyondRecord) {
    checkStringSizeBeyondRecord<ListCodec>(directory());
}

TEST_F(CollectionPropertyLoaderCorruptionTest, mapStringSizeBeyondRecord) {
    checkStringSizeBeyondRecord<MapCodec>(directory());
}

TEST_F(CollectionPropertyLoaderCorruptionTest, listEmbeddingCountWrapping) {
    checkEmbeddingCountWrapping<ListCodec>(path("lists"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, mapEmbeddingCountWrapping) {
    checkEmbeddingCountWrapping<MapCodec>(path("maps"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, listUnknownCellTag) {
    checkUnknownCellTag<ListCodec>(path("lists"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, mapUnknownCellTag) {
    checkUnknownCellTag<MapCodec>(path("maps"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, listElementMissing) {
    checkKeyOrElementMissing<ListCodec>(path("lists"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, mapEntryMissing) {
    checkKeyOrElementMissing<MapCodec>(path("maps"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, listPathCountWrapping) {
    checkPathCountWrapping<ListCodec>(path("lists"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, mapPathCountWrapping) {
    checkPathCountWrapping<MapCodec>(path("maps"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, listInvalidBool) {
    checkInvalidBool<ListCodec>(path("lists"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, mapInvalidBool) {
    checkInvalidBool<MapCodec>(path("maps"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, listTrailingBytesInRecord) {
    checkTrailingBytesInRecord<ListCodec>(path("lists"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, mapTrailingBytesInRecord) {
    checkTrailingBytesInRecord<MapCodec>(path("maps"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, listTrailingBytesInNestedMap) {
    checkTrailingBytesInNested<ListCodec>(path("lists"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, mapTrailingBytesInNestedList) {
    checkTrailingBytesInNested<MapCodec>(path("maps"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, listTrailingBytesInStream) {
    checkTrailingBytesInStream<ListCodec>(path("lists"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, mapTrailingBytesInStream) {
    checkTrailingBytesInStream<MapCodec>(path("maps"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, listNestedMapTruncatedAtEveryOffset) {
    checkNestedOtherKindTruncatedAtEveryOffset<ListCodec, MapCodec>(directory());
}

TEST_F(CollectionPropertyLoaderCorruptionTest, mapNestedListTruncatedAtEveryOffset) {
    checkNestedOtherKindTruncatedAtEveryOffset<MapCodec, ListCodec>(directory());
}

TEST_F(CollectionPropertyLoaderCorruptionTest, listSmallestEntriesLoad) {
    checkSmallestEntriesLoad<ListCodec>(path("lists"));
}

TEST_F(CollectionPropertyLoaderCorruptionTest, mapSmallestEntriesLoad) {
    checkSmallestEntriesLoad<MapCodec>(path("maps"));
}
