#include "TuringTest.h"

#include <stddef.h>
#include <stdint.h>

#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "FilePageReader.h"
#include "FilePageWriter.h"
#include "Graph.h"
#include "JobSystem.h"
#include "Path.h"
#include "TuringException.h"
#include "datapart/DataPart.h"
#include "datapart/EdgeRecord.h"
#include "dump/DumpConfig.h"
#include "dump/GraphDumper.h"
#include "dump/GraphLoader.h"
#include "dump/PropertyContainerDumper.h"
#include "dump/PropertyIndexerDumper.h"
#include "dump/PropertyIndexerLoader.h"
#include "metadata/GraphMetadata.h"
#include "properties/PropertyContainer.h"
#include "reader/GraphReader.h"
#include "versioning/Transaction.h"
#include "writers/GraphWriter.h"

using namespace db;
using namespace turing::test;

class OutOfBoundsPartPropertyLoadTest : public TuringTest {
protected:
    void initialize() override {
        _jobSystem = std::make_unique<JobSystem>();
        _jobSystem->init();

        _dumpPath = fs::Path {_outDir} / "dump";
        _graph = Graph::create("bounded", fs::Path {_outDir} / "bounded");

        GraphWriter writer(_graph.get(), _jobSystem.get());
        const NodeID alice = writer.addNode({"Person"});
        const NodeID bob = writer.addNode({"Person"});
        const NodeID carol = writer.addNode({"Person"});
        writer.addNodeProperty<types::Int64>(alice, "age", int64_t {30});
        writer.addNodeProperty<types::Int64>(bob, "age", int64_t {40});
        writer.addNodeProperty<types::Int64>(carol, "age", int64_t {50});

        const EdgeRecord aliceBob = writer.addEdge("KNOWS", alice, bob);
        const EdgeRecord bobCarol = writer.addEdge("KNOWS", bob, carol);
        writer.addEdgeProperty<types::Int64>(aliceBob, "since", int64_t {2001});
        writer.addEdgeProperty<types::Int64>(bobCarol, "since", int64_t {2002});
        ASSERT_TRUE(writer.submit());

        const auto dumpRes = GraphDumper::dump(_graph.get(), _dumpPath);
        ASSERT_TRUE(dumpRes) << dumpRes.error().fmtMessage();

        const auto partDirs = (_dumpPath / "dataparts").listDir();
        ASSERT_TRUE(partDirs);

        for (const fs::Path& partDir : partDirs.value()) {
            if ((partDir / "node-prop-indexer").exists()) {
                _partDir = partDir;
            }
        }

        ASSERT_TRUE(_partDir.exists());
    }

    void terminate() override {
        _jobSystem->terminate();
    }

    PropertyTypeID propertyOf(const GraphReader& reader, std::string_view name) {
        const std::optional<PropertyType> property = reader.getMetadata().propTypes().get(name);
        EXPECT_TRUE(property.has_value());

        return property->_id;
    }

    void expectLoadFails() {
        std::unique_ptr<Graph> loadedGraph = Graph::create();
        const auto loadRes = GraphLoader::load(loadedGraph.get(), _dumpPath);
        EXPECT_FALSE(loadRes);
    }

    std::unique_ptr<JobSystem> _jobSystem;
    fs::Path _dumpPath;
    fs::Path _partDir;
    std::unique_ptr<Graph> _graph;
};

TEST_F(OutOfBoundsPartPropertyLoadTest, anIndexerRangePastItsContainerFailsTheLoad) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const PropertyTypeID age = propertyOf(reader, "age");
    const fs::Path indexerFile = _partDir / "node-prop-indexer";

    PropertyIndexer indexer;
    {
        auto pageReader = fs::FilePageReader::open(indexerFile, DumpConfig::PAGE_SIZE);
        ASSERT_TRUE(pageReader);

        PropertyIndexerLoader loader(pageReader.value());
        ASSERT_TRUE(loader.load(reader.getMetadata(), indexer));
    }

    LabelSetPropertyIndexer& ageIndexer = indexer.at(age);
    ASSERT_NE(ageIndexer.begin(), ageIndexer.end());

    std::vector<PropertyRange>& ranges = ageIndexer.begin()->second;
    ASSERT_FALSE(ranges.empty());
    ranges.back()._count += 5;

    {
        auto writer = fs::FilePageWriter::open(indexerFile, DumpConfig::PAGE_SIZE);
        ASSERT_TRUE(writer);

        PropertyIndexerDumper dumper(writer.value());
        ASSERT_TRUE(dumper.dump(indexer));
    }

    expectLoadFails();
}

TEST_F(OutOfBoundsPartPropertyLoadTest, anEdgePropertyPastThePartsEdgesFailsTheLoad) {
    const FrozenCommitTx transaction = _graph->openTransaction();
    const GraphReader reader = transaction.readGraph();
    const PropertyTypeID since = propertyOf(reader, "since");

    const DataPart& part = *reader.dataparts().back();
    const size_t endEdgeID = part.getFirstEdgeID().getValue() + part.getEdgeContainerSize();

    TypedPropertyContainer<types::Int64> container;
    container.add(EntityID {endEdgeID + 1}, std::optional<int64_t> {2001});

    {
        const fs::Path propertyFile = _partDir / ("edge-props-" + std::to_string(since.getValue()));
        ASSERT_TRUE(propertyFile.exists());

        auto writer = fs::FilePageWriter::open(propertyFile, DumpConfig::PAGE_SIZE);
        ASSERT_TRUE(writer);

        TrivialPropertyContainerDumper<types::Int64> dumper(writer.value());
        ASSERT_TRUE(dumper.dump(container));
    }

    expectLoadFails();
}

int main(int argc, char** argv) {
    return turingTestMain(argc, argv);
}
