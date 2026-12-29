set(storage_sources
        Graph.cpp
        ChangeManager.cpp
        DebugDump.cpp
        GraphPath.cpp
        CellOrder.cpp
        CorruptEncodingException.cpp
        CellTag.cpp
        EntityIDSet.cpp
        QueryTypeName.cpp

        buffers/BufferChunk.cpp
        buffers/ChunkArena.cpp
        buffers/ChunkCache.cpp
        buffers/ChunkDecayThread.cpp
        buffers/ChunkFreeRuns.cpp
        buffers/ChunkPages.cpp
        buffers/ChunkVector.cpp
        buffers/RawBuffer.cpp
        buffers/SpanBuffer.cpp
        buffers/StringBuffer.cpp

        datapart/DataPart.cpp
        datapart/NodeContainer.cpp
        datapart/EdgeContainer.cpp
        datapart/EdgeCounts.cpp
        datapart/DegreeProducts.cpp

        embedding/EmbeddingBucket.cpp
        embedding/EmbeddingContainer.cpp

        list/EncodedList.cpp
        list/ListByteBuffer.cpp
        list/ListBuffer.cpp
        list/ListContainer.cpp
        list/ListHash.cpp
        list/ListTable.cpp
        list/CellViewBuffer.cpp
        list/ListWriteCursor.cpp
        list/PathTrie.cpp

        map/EncodedMap.cpp
        map/MapByteBuffer.cpp
        map/MapBuffer.cpp
        map/MapEntryViewBuffer.cpp
        map/MapWriteCursor.cpp
        map/MapContainer.cpp
        map/MapHash.cpp

        metadata/DateTime.cpp
        metadata/Duration.cpp
        metadata/EdgeBranchingCache.cpp
        metadata/EdgeTypeMap.cpp
        metadata/PropertyType.cpp
        metadata/PropertyTypeMap.cpp
        metadata/LabelMap.cpp
        metadata/LabelSetMap.cpp
        metadata/Point.cpp
        metadata/TokenName.cpp

        views/EntityPropertyView.cpp
        views/GraphView.cpp
        views/NodeEdgeView.cpp

        reader/GraphReader.cpp

        iterators/GetInEdgesIterator.cpp
        iterators/GetInEdgesByTypeIterator.cpp
        iterators/GetInEdgesByLabelIterator.cpp
        iterators/GetInEdgesByTypeAndLabelIterator.cpp
        iterators/GetPropertiesWithNullIterator.cpp
        iterators/GetNodeLabelSetIterator.cpp
        iterators/GetEdgeTypesIterator.cpp
        iterators/GetOutEdgesIterator.cpp
        iterators/GetOutEdgesByTypeIterator.cpp
        iterators/GetOutEdgesByLabelIterator.cpp
        iterators/GetOutEdgesByTypeAndLabelIterator.cpp
        iterators/GetEdgesIterator.cpp
        iterators/ScanEdgesByTypeIterator.cpp
        iterators/GetNodeViewsIterator.cpp
        iterators/PartDirectory.cpp
        iterators/PartIterator.cpp
        iterators/ScanEdgesIterator.cpp
        iterators/ScanEdgePropertiesIterator.cpp
        iterators/ScanInEdgesByTargetLabelIterator.cpp
        iterators/ScanNodePropertiesIterator.cpp
        iterators/ScanNodePropertiesByLabelIterator.cpp
        iterators/ScanNodesByLabelIterator.cpp
        iterators/ScanNodesByPropertyValueIterator.cpp
        iterators/ScanNodesIterator.cpp
        iterators/ScanLabelsIterator.cpp
        iterators/ScanEdgeTypesIterator.cpp
        iterators/ScanPropertyTypesIterator.cpp
        iterators/ScanOutEdgesBySourceLabelIterator.cpp
        iterators/ScanEdgesByEndpointLabelsChunkWriter.cpp
        iterators/MatchLabelSetIterator.cpp
        iterators/NeighbourhoodSampleIterator.cpp
        iterators/PathCycleTable.cpp
        iterators/PathDistanceIndex.cpp
        iterators/PathExplorator.cpp
        iterators/PathHopFilter.cpp
        iterators/PathLabelHopFilter.cpp
        iterators/PathReachTable.cpp
        iterators/PathTargetIndex.cpp
        iterators/ReversedPathExplorator.cpp

        iterators/TombstoneFilter.cpp

        samplers/GraphSAGESampler.cpp

        columns/Block.cpp
        columns/Column.cpp
        columns/ColumnAppend.cpp
        columns/ColumnConst.cpp
        columns/ColumnStringTable.cpp
        columns/Functions.cpp
        columns/IndexTypeError.cpp
        columns/ListMembership.cpp
        columns/OperandTypeError.cpp

        dataframe/Dataframe.cpp
        dataframe/NamedColumn.cpp

        indexers/EdgeIndexer.cpp

        indexes/StringIndex.cpp
        indexers/StringPropertyIndexer.cpp

        indexes/IndexManager.cpp

        properties/PropertyContainer.cpp
        properties/PropertyManager.cpp

        indexes/PropertyHashIndex.cpp

        writers/DataPartBuilder.cpp
        writers/GraphWriter.cpp
        writers/MetadataBuilder.cpp

        mergers/DataPartMerger.cpp
        mergers/DataPartMergeResult.cpp

        versioning/CommitResult.cpp
        versioning/ChangeResult.cpp
        versioning/VersionController.cpp
        versioning/Change.cpp
        versioning/ChangeAccessor.cpp
        versioning/CommitHash.cpp
        versioning/CommitData.cpp
        versioning/CommitStatistics.cpp
        versioning/PropertyCounts.cpp
        versioning/PropertyStatistics.cpp
        statistics/StatisticsWriter.cpp
        statistics/StatisticsLoader.cpp
        statistics/DistinctValueHash.cpp
        statistics/PropertySketchBuilder.cpp
        statistics/MostCommonValues.cpp
        statistics/PropertySketches.cpp
        versioning/Commit.cpp
        versioning/CommitView.cpp
        versioning/CommitBuilder.cpp
        versioning/PendingAdjacency.cpp
        versioning/ScannedEntities.cpp
        versioning/ChangeRebaser.cpp
        versioning/ChangeConflictChecker.cpp
        versioning/EmbeddingDimensionChecker.cpp
        versioning/MetadataRebaser.cpp
        versioning/DataPartRebaser.cpp
        versioning/EntityIDRebaser.cpp
        versioning/Transaction.cpp
        versioning/CommitHistory.cpp
        versioning/CommitHistoryBuilder.cpp
        versioning/CommitHistoryRebaser.cpp
        versioning/CommitWriteBuffer.cpp
        versioning/CommitJournal.cpp
        versioning/WriteSet.cpp
        versioning/Tombstones.cpp
        versioning/TombstoneSet.cpp
        versioning/VersionControlException.cpp
        versioning/TombstoneRanges.cpp

        comparators/DataPartComparator.cpp
        comparators/StringIndexerComparator.cpp
        comparators/CommitViewComparator.cpp
        comparators/WriteSetComparator.cpp
        comparators/TombstoneSetComparator.cpp
        comparators/GraphComparator.cpp

        dump/GraphLoader.cpp
        dump/GraphDumper.cpp
        dump/DataPartLoader.cpp
        dump/CommitDumper.cpp
        dump/CommitLoader.cpp
        dump/DataPartDumper.cpp
        dump/DumpResult.cpp
        dump/LoadGraphResult.cpp
        dump/DumpUtils.cpp
        dump/LoadUtils.cpp
        dump/StringIndexerDumper.cpp
        dump/StringIndexerLoader.cpp
        dump/EmbeddingPropertyContainerDumper.cpp
        dump/CollectionPropertyContainerDumper.cpp
        dump/EmbeddingPropertyContainerLoader.cpp
        dump/CollectionPropertyContainerLoader.cpp
        dump/CommitJournalDumper.cpp
        dump/CommitJournalLoader.cpp
        dump/CommitMetaDataDumper.cpp
        dump/TombstonesDumper.cpp
        dump/TombstonesLoader.cpp
        dump/EdgeCountsDumper.cpp
        dump/EdgeCountsLoader.cpp
        dump/DegreeProductsDumper.cpp
        dump/DegreeProductsLoader.cpp
      )

add_library(turing_db_storage_s STATIC ${storage_sources})

target_include_directories(turing_db_storage_s
    PUBLIC  ${CMAKE_CURRENT_SOURCE_DIR}
            ${BUILD_INFO_INCLUDE_DIR})

target_link_libraries(turing_db_storage_s
    PRIVATE turing_db_jobs_s
            utf8proc::utf8proc
            nlohmann_json
    PUBLIC  turing_db_base_s
            turing_db_io_fs_s
            turing_common_s
            range-v3)
