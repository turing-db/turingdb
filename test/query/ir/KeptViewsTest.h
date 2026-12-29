#pragma once

#include <stddef.h>

#include <string_view>

#include "mlir/Dialect/Func/IR/FuncOps.h"

#include "NLFunctionData.h"

#include "versioning/ChangeID.h"

#include "IRTestRows.h"
#include "WriteQueryTest.h"

namespace db {
class CommitWriteBuffer;
class MetadataBuilder;
class NLExecutor;
class ProcedureManager;
}

namespace turing::test {

// What a buffer keeps of a query's views: the rows it emits at small chunk sizes, which must be
// those of one step, and the values its store copied once a run at function scope ended
class KeptViewsTest : public WriteQueryTest {
public:
    // The values the store of a buffer's reset data holds
    using ValueCountFunction = size_t (*)(const db::NLFunctionData* resetData);

protected:
    virtual void runExecutor(db::NLExecutor& executor);

    void expectTheRowsOfOneStep(std::string_view query);

    // The values the buffer whose reset @param reset runs at function scope copied in a run of
    // @param query at chunk size 2
    void storedValueCount(std::string_view query,
                          db::NLHandlerFunction reset,
                          ValueCountFunction valueCount,
                          size_t& count);

    // The same for a run of @param query in the change @param changeID, over what the change
    // has written
    void storedValueCount(std::string_view query,
                          const db::ChangeID& changeID,
                          db::NLHandlerFunction reset,
                          ValueCountFunction valueCount,
                          size_t& count);

    // The rows of the nl program @param programText at @param chunkSize, sorted, and the values
    // the buffer whose reset @param reset runs at function scope copied
    void runProgram(std::string_view programText,
                    size_t chunkSize,
                    db::NLHandlerFunction reset,
                    ValueCountFunction valueCount,
                    Rows& rows,
                    size_t& count);

    // The same for a program of the db dialect, lowered first
    void runDBProgram(std::string_view programText,
                      size_t chunkSize,
                      db::NLHandlerFunction reset,
                      ValueCountFunction valueCount,
                      Rows& rows,
                      size_t& count);

private:
    void sortedRowsAt(std::string_view query, size_t chunkSize, Rows& rows);

    void runQueryProgram(std::string_view query,
                         const db::GraphView& view,
                         const db::ProcedureManager* procedures,
                         db::CommitWriteBuffer* writeBuffer,
                         db::MetadataBuilder* metadataBuilder,
                         db::NLHandlerFunction reset,
                         ValueCountFunction valueCount,
                         size_t& count);

    void runText(std::string_view programText,
                 bool lowers,
                 size_t chunkSize,
                 db::NLHandlerFunction reset,
                 ValueCountFunction valueCount,
                 Rows& rows,
                 size_t& count);

    void executeFunction(mlir::func::FuncOp function,
                         const db::GraphView& view,
                         db::CommitWriteBuffer* writeBuffer,
                         db::MetadataBuilder* metadataBuilder,
                         size_t chunkSize,
                         db::NLHandlerFunction reset,
                         ValueCountFunction valueCount,
                         Rows& rows,
                         size_t& count);
};

}
