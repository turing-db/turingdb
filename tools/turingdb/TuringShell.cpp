#include "TuringShell.h"

#include <fcntl.h>
#include <poll.h>
#include <stdio.h>
#include <regex>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/wait.h>
#include <unistd.h>
#include <termios.h>
#include <iostream>
#include <variant>

#include <argparse.hpp>
#include <linenoise.h>
#include <spdlog/spdlog.h>
#include <spdlog/sinks/base_sink.h>
#include <spdlog/sinks/stdout_color_sinks.h>
#include <termcolor/termcolor.hpp>
#include <range/v3/view/drop.hpp>

#ifdef CALLGRIND_PROFILE
#include <valgrind/callgrind.h>
#endif

#include "TuringDB.h"
#include "Graph.h"
#include "SystemManager.h"
#include "LineNoiseHandle.h"
#include "ShellCompletion.h"
#include "ShellTable.h"
#include "LocalMemory.h"
#include "CypherAST.h"
#include "CypherParser.h"
#include "ParameterValueReader.h"
#include "SystemAccessor.h"
#include "ParameterValue.h"

#include "NLOutputSink.h"

#include "columns/Block.h"
#include "columns/Column.h"
#include "columns/ColumnVector.h"
#include "columns/ColumnConst.h"
#include "columns/ColumnOptVector.h"
#include "columns/AllowedKinds.h"
#include "columns/ColumnOperatorDispatcher.h"
#include "dataframe/Dataframe.h"
#include "dataframe/NamedColumn.h"
#include "GraphPath.h"
#include "PathView.h"

#include "CellTag.h"
#include "map/MapEntryView.h"
#include "metadata/PropertyNull.h"
#include "metadata/PropertyType.h"
#include "CellView.h"
#include "CellUtils.h"

#include "versioning/ChangeResult.h"
#include "versioning/CommitBuilder.h"
#include "versioning/Transaction.h"

#include "FileUtils.h"

#include "Panic.h"
#include "Profiler.h"

using namespace db;

namespace rg = ranges;
namespace rv = ranges::views;

namespace {

constexpr size_t HISTORY_MAX_LEN = 1500;
const std::string DEFAULT_HISTORY_FILE = ".turing_history";
const char* whiteChars = " \n\r\t";

// Remove whitespace in front of a string
inline void trim(std::string& str) {
    str.erase(str.begin(), std::find_if(str.begin(), str.end(),
                                        [](char ch) {
                                            return !isspace(ch);
                                        }));
}

inline std::string_view getFirstWord(const std::string& str) {
    const auto pos = str.find_first_of(" \t\r\n");
    if (pos == std::string::npos) {
        return std::string_view(str.c_str(), str.size());
    }

    return std::string_view(str.c_str(), pos);
}

void extractWords(std::vector<std::string>& words, const std::string& line) {
    size_t pos = 0;
    while (pos < line.size()) {
        // Skip whitespace
        pos = line.find_first_not_of(whiteChars, pos);
        if (pos == std::string::npos) {
            // We went to the end of the line
            return;
        }

        // Get position of the end of the word
        size_t newPos = line.find_first_of(whiteChars, pos);
        if (newPos == std::string::npos) {
            newPos = line.size();
        }

        words.emplace_back(std::string(line.c_str() + pos, newPos - pos));
        pos = newPos;
    }
}

bool isParameterName(std::string_view name) {
    if (name.empty()) {
        return false;
    }

    return std::all_of(name.begin(), name.end(), [](char ch) { return isalnum(ch) || ch == '_'; });
}

bool isShowParametersCommand(const std::string& line) {
    std::vector<std::string> words;
    extractWords(words, line);

    if (words.size() != 2) {
        return false;
    }

    std::string& lastWord = words.back();
    if (lastWord.ends_with(';')) {
        lastWord.pop_back();
    }

    return strcasecmp(words[0].c_str(), "SHOW") == 0 && strcasecmp(lastWord.c_str(), "PARAMETERS") == 0;
}

// Commands
void helpCommand(const TuringShell::Command::Words& args, TuringShell& shell, std::string& line) {
    shell.printHelp();
}

void quitCommand(const TuringShell::Command::Words& args, TuringShell& shell, std::string& line) {
    shell.stop();
}

void changeDBCommand(const TuringShell::Command::Words& args, TuringShell& shell, std::string& line) {
    std::string graphName;
    argparse::ArgumentParser argParser("cd",
                                       "",
                                       argparse::default_arguments::help,
                                       false);
    argParser.add_description("Print Turing Shell help");
    argParser.add_argument("graph")
        .nargs(1)
        .metavar("graph_name")
        .store_into(graphName);

    try {
        argParser.parse_args(args);
    } catch (const std::exception& e) {
        spdlog::error("Error parsing arguments: {}", e.what());
        return;
    }

    if (graphName.empty()) {
        spdlog::error("Graph name can not be empty");
        return;
    }

    if (!shell.setGraphName(graphName)) {
        spdlog::error("Graph {} does not exist", graphName);
        return;
    }
}

void checkoutCommand(const TuringShell::Command::Words& args, TuringShell& shell, std::string& line) {
    std::string hashStr;

    argparse::ArgumentParser argParser("checkout", "", argparse::default_arguments::help, false);
    argParser.add_description("Checkout specific commit or change of current graph");
    argParser.add_argument("hash")
        .nargs(1)
        .metavar("hash")
        .default_value("")
        .help("Commit hash or change-{id}")
        .store_into(hashStr);

    try {
        argParser.parse_args(args);
    } catch (const std::exception& e) {
        spdlog::error("Error parsing arguments: {}", e.what());
        return;
    }

    constexpr std::string_view changePrefix = "change-";

    if (hashStr.empty()) {
        shell.setChangeID(ChangeID::head());
        return;
    }

    if (hashStr.size() > changePrefix.size()) {
        if (hashStr.substr(0, changePrefix.size()) == changePrefix) {
            // Parsing a change
            hashStr = hashStr.substr(changePrefix.size());
            const auto changeRes = ChangeID::fromString(hashStr);

            if (!changeRes) {
                spdlog::error("{} is not a valid change id", hashStr);
                return;
            }

            const auto currentChange = shell.getChangeID();

            if (currentChange != changeRes.value()) {
                shell.setChangeID(changeRes.value());
            }

            return;
        }
    }

    const auto hashRes = CommitHash::fromString(hashStr);

    if (!hashRes) {
        spdlog::error("{} is not a valid commit hash", hashStr);
        return;
    }

    const auto currentCommit = shell.getCommitHash();

    if (currentCommit != hashRes.value()) {
        shell.setCommitHash(hashRes.value());
    }
}

void quietCommand(const TuringShell::Command::Words& args, TuringShell& shell, std::string& line) {
    if (args.size() != 1) {
        spdlog::error("The quiet command does not accept any argument");
        return;
    }

    shell.setQuiet(true);
}

void unquietCommand(const TuringShell::Command::Words& args, TuringShell& shell, std::string& line) {
    if (args.size() != 1) {
        spdlog::error("The unquiet command does not accept any argument");
        return;
    }

    shell.setQuiet(false);
}

#ifdef CALLGRIND_PROFILE
void profilerCommand(const TuringShell::Command::Words& args, TuringShell& shell, std::string& line) {
    if (args.size() != 2) {
        spdlog::error("The profiler command takes start or stop");
        return;
    }

    if (args[1] == "start") {
        CALLGRIND_ZERO_STATS;
        CALLGRIND_START_INSTRUMENTATION;
    } else if (args[1] == "stop") {
        CALLGRIND_STOP_INSTRUMENTATION;
        CALLGRIND_DUMP_STATS;
    } else {
        spdlog::error("The profiler command takes start or stop");
    }
}
#endif

void readCommand(const TuringShell::Command::Words& args, TuringShell& shell, std::string& line) {
    std::string fileName;

    argparse::ArgumentParser argParser("read", "", argparse::default_arguments::help, false);
    argParser.add_description("Execute a script from the local file system");
    argParser.add_argument("file")
        .nargs(1)
        .metavar("file")
        .store_into(fileName);

    try {
        argParser.parse_args(args);
    } catch (const std::exception& e) {
        spdlog::error("Error parsing arguments: {}", e.what());
        return;
    }

    std::string expandedPath;
    FileUtils::expandPath(fileName, expandedPath);
    if (!FileUtils::readContent(expandedPath, line)) {
        spdlog::error("Can not read content of file {}", expandedPath);
        line.clear();
        return;
    }
}

void connectCommand(const TuringShell::Command::Words& args, TuringShell& shell, std::string& line) {
    std::string address;
    std::string port;

    argparse::ArgumentParser argParser("connect", "", argparse::default_arguments::help, false);
    argParser.add_description("Connect to a remote turingdb server");
    argParser.add_argument("address")
        .nargs(1)
        .metavar("addr")
        .default_value("127.0.0.1")
        .help("The address of the server you want to connect to")
        .store_into(address);

    argParser.add_argument("port")
        .nargs(1)
        .metavar("port")
        .default_value("6666")
        .help("The port of the server you want to connect to")
        .store_into(port);

    try {
        argParser.parse_args(args);
    } catch (const std::exception& e) {
        spdlog::error("Error parsing arguments: {}", e.what());
        return;
    }

    try {
        shell.connectRemote(address, port);
    } catch (const TuringException& e) {
        spdlog::error("Could not connect to client: {}", e.what());
    }
}

void disconnectCommand(const TuringShell::Command::Words& args, TuringShell& shell, std::string& line) {
    if (args.size() != 1) {
        spdlog::error("The disconnect command does not accept any argument");
        return;
    }

    shell.disconnectRemote();
}

void shCommand(const TuringShell::Command::Words& args, TuringShell& shell, std::string& line) {
    // Get the user's shell from $SHELL, fallback to /bin/bash
    const char* shellPath = getenv("SHELL");
    if (shellPath == nullptr) {
        shellPath = "/bin/bash";
    }

    const pid_t pid = fork();
    if (pid == -1) {
        spdlog::error("Failed to fork process");
        return;
    }

    if (pid == 0) {
        // Child process
        if (args.size() < 2) {
            // No arguments: open interactive shell
            execl(shellPath, shellPath, nullptr);
        } else {
            // Build the command from all arguments after "sh"
            std::string cmd;
            for (size_t i = 1; i < args.size(); ++i) {
                if (i > 1) {
                    cmd += ' ';
                }
                cmd += args[i];
            }
            // Execute the command in the user's shell
            execl(shellPath, shellPath, "-c", cmd.c_str(), nullptr);
        }
        // If execl returns, it failed
        exit(EXIT_FAILURE);
    }

    // Parent process: wait for child to complete
    int status = 0;
    waitpid(pid, &status, 0);

    if (WIFEXITED(status)) {
        const int exitCode = WEXITSTATUS(status);
        if (exitCode != 0) {
            spdlog::warn("Command exited with status {}", exitCode);
        }
    } else if (WIFSIGNALED(status)) {
        spdlog::warn("Command terminated by signal {}", WTERMSIG(status));
    }
}

}

TuringShell::TuringShell(TuringDB& turingDB,
                         LocalMemory* mem,
                         LineNoiseHandle* lineNoiseHandle)
    : _turingDB(turingDB),
    _client("127.0.0.1", "6666", mem),
    _mem(mem),
    _lineNoiseHandle(lineNoiseHandle)
{
    if (::pipe(_stopPipe) != 0) {
        panic("Could not create the shell stop pipe: {}", strerror(errno));
    }

    ::fcntl(_stopPipe[0], F_SETFD, FD_CLOEXEC);
    ::fcntl(_stopPipe[1], F_SETFD, FD_CLOEXEC);
    ::fcntl(_stopPipe[1], F_SETFL, O_NONBLOCK);

    _localCommands.emplace("q", Command {quitCommand});
    _localCommands.emplace("quit", Command {quitCommand});
    _localCommands.emplace("exit", Command {quitCommand});
    _localCommands.emplace("help", Command {helpCommand});
    _localCommands.emplace("cd", Command {changeDBCommand});
    _localCommands.emplace("checkout", Command {checkoutCommand});
    _localCommands.emplace("quiet", Command {quietCommand});
    _localCommands.emplace("unquiet", Command {unquietCommand});
    _localCommands.emplace("read", Command {readCommand});
#ifdef CALLGRIND_PROFILE
    _localCommands.emplace("profiler", Command {profilerCommand});
#endif
    _localCommands.emplace("sh", Command {shCommand});
    _localCommands.emplace("shell", Command {shCommand});
    _localCommands.emplace("connect", Command {connectCommand});
    _localCommands.emplace("disconnect", Command {disconnectCommand});

    for (const auto& [name, command] : _localCommands) {
        _completion.addCommand(name);
    }

    _completion.install();
}

TuringShell::~TuringShell() {
    ::close(_stopPipe[0]);
    ::close(_stopPipe[1]);
}

void TuringShell::startLoop() {
    // Without a terminal linenoise reads lines through stdio, and poll() on stdin
    // cannot see the lines stdio has already buffered
    setvbuf(stdin, nullptr, _IONBF, 0);

    // Prepare prompt
    char* line = nullptr;
    std::string shellPrompt = composePrompt();

    // History settings
    linenoiseHistorySetMaxLen(HISTORY_MAX_LEN);

    // Get history file path
    const char* homeEnvVar = getenv("HOME");
    if (!homeEnvVar) {
        panic("$HOME environment variable not found");
    }

    const std::string historyFilePath = std::string(homeEnvVar) + "/" + DEFAULT_HISTORY_FILE;

    const int restoreRes = linenoiseHistoryLoad(historyFilePath.c_str());
    if (restoreRes < 0) {
        spdlog::error("Can not restore history from file {}", historyFilePath);
    }

    while (_running.load()) {
        // Async Lineoise API
        _lineNoiseHandle->startEditing(shellPrompt.c_str());

        line = linenoiseEditMore;
        while (line == linenoiseEditMore && waitForInput()) {
            errno = 0;
            line = linenoiseEditFeed(_lineNoiseHandle->getState());
        }

        _lineNoiseHandle->stopEditing();

        if (line == linenoiseEditMore) {
            break;
        } else if (line == nullptr) {
            if (errno == EAGAIN) {
                // Ctrl+C -> Just redisplay the prompt
                fmt::println("If you meant to exit the shell, use 'Ctrl+D' instead.");
                shellPrompt = composePrompt();
                continue;
            }

            // Ctrl+D (EOF) or error — actually quit
            break;
        }

        std::string lineStr(line);
        if (lineStr.empty()) {
            linenoiseFree(line);
            continue;
        }

        processLine(lineStr);
        linenoiseHistoryAdd(line);

        shellPrompt = composePrompt();
        linenoiseFree(line);
    }

    if (linenoiseHistorySave(historyFilePath.c_str()) < 0) {
        spdlog::error("Failed to save history file {}", historyFilePath);
    }
}

std::string TuringShell::composePrompt() {
    if (_remoteConnected) {
        const auto remoteCommit = _client.getCommitHash();
        const auto remoteGraph = _client.getGraphName();
        return remoteCommit == CommitHash::head()
                 ? fmt::format("{}:{}> ", _remoteAddress, remoteGraph)
                 : fmt::format("{}:{}(detached {})> ", _remoteAddress, remoteGraph, remoteCommit);
    }

    const std::string basePrompt = "turing";
    if (_changeID == ChangeID::head()) {
        return _hash == CommitHash::head()
                 ? fmt::format("{}:{}> ", basePrompt, _graphName)
                 : fmt::format("{}:{}(detached {})> ", basePrompt, _graphName, _hash);
    }

    return _hash == CommitHash::head()
             ? fmt::format("{}:{}@{}> ", basePrompt, _graphName, _changeID)
             : fmt::format("{}:{}@{}(detached {})> ", basePrompt, _graphName, _changeID, _hash);
}

void asString(std::string& out, const db::PathView path) {
    const std::span<const uint64_t> ids = path.getIDs();
    for (size_t position = 0; position < ids.size(); position++) {
        if (position > 0) {
            out += ", ";
        }

        if (db::GraphPath::isNodeAt(position)) {
            out += fmt::format("({})", ids[position]);
        } else {
            out += fmt::format("[{}]", ids[position]);
        }
    }
}

void asString(std::string& out, const db::GraphPath& path) {
    if (path.isNull()) {
        out += "null";
        return;
    }

    asString(out, db::PathView {path.getIDs()});
}

void asString(std::string& out, db::ValueType v) {
    out += ValueTypeName::value(v);
}

void asString(std::string& out, const db::DateTime v) {
    db::DateTime::format(out, v);
}

void asString(std::string& out, const db::Duration v) {
    db::Duration::format(out, v);
}

void asString(std::string& out, const db::Point v) {
    db::Point::format(out, v);
}

template <int I, int Radix>
void asString(std::string& out, const TemplateCommitHash<I, Radix>& hash) {
    hash.appendString(out);
}

void asString(std::string& out, const PropertyNull) {
    out += "null";
}

// An entity an OPTIONAL MATCH did not match is an invalid ID, which reads as null
template <db::IntegralType T, int Tag>
void asString(std::string& out, const db::ID<T, Tag>& id) {
    if (!id.isValid()) {
        out += "null";
        return;
    }

    out += fmt::format("{}", id.getValue());
}

void asString(std::string& out, std::span<const float> embedding) {
    out += "[";

    if (embedding.size() > 0) {
        out += fmt::format("{}", embedding[0]);

        for (size_t i = 1; i < embedding.size(); ++i) {
            out += ", ";
            out += fmt::format("{}", embedding[i]);
        }
    }

    out += "]";
}

void asString(std::string& out, const CellView v);

// Forward declared so the generic and optional overloads below resolve a list or a map to
// this one, and so the CellView overload sees them: an element may be either
void asString(std::string& out, ListView lv);
void asString(std::string& out, MapView mv);

template <typename T>
void asString(std::string& out, const T& value) {
    // @_ref HistoryStep uses double escaped new line (\\n) so that it is valid JSON
    // if the `/query -d "history"` endpoint is hit. When writing to CLI we replace double
    // escaped with single escape so that it is rendered in terminal correctly.
    if constexpr (std::same_as<T, std::string>) {
        const std::regex re(R"(\\n)");
        out += std::regex_replace(value, re, "\n");
        return;
    }

    if constexpr (std::same_as<T, CustomBool>) {
        out += fmt::format("{}", value._boolean);
    } else {
        out += fmt::format("{}", value);
    }
}

template <typename T>
void asString(std::string& out, const std::optional<T>& value) {
    if (value) {
        asString(out, *value);
    } else {
        out += "null";
    }
}

void asString(std::string& out, const CellView v) {
    const auto writeTyped = [&out]<typename T>(const CellView ele) {
        const T typed = ele.getAs<T>();
        asString(out, typed);
    };

    const CellTag tag = v.getTag();
    CellTagDispatcher writer {._tag = tag};
    writer.execute(writeTyped, v);
}

void asString(std::string& out, const ListView lv) {
    if (lv.empty()) {
        out += "[]";
        return;
    }

    out += '[';

    const CellView fst = lv.front();
    asString(out, fst);

    for (const CellView ele : lv.elements() | rv::drop(1)) {
        out += ", ";
        asString(out, ele);
    }

    out += ']';
}

void entryAsString(std::string& out, MapEntryView v) {
    out += v.getKey();
    out += " : ";

    asString(out, v.getValue());
}

void asString(std::string& out, const MapView mv) {
    if (mv.empty()) {
        out += "{}";
        return;
    }

    out += '{';

    const MapEntryView fst = mv.front();
    entryAsString(out, fst);

    for (const MapEntryView ele : mv.entries() | rv::drop(1)) {
        out += ", ";
        entryAsString(out, ele);
    }

    out += '}';
}

void asString(std::string& out, const ParameterValue& root) {
    using Item = std::variant<const ParameterValue*, std::string_view>;

    std::vector<Item> worklist;
    worklist.emplace_back(&root);

    while (!worklist.empty()) {
        const Item item = worklist.back();
        worklist.pop_back();

        if (const std::string_view* text = std::get_if<std::string_view>(&item)) {
            out += *text;
            continue;
        }

        const ParameterValue& value = *std::get<const ParameterValue*>(item);
        if (value.isNull()) {
            out += "null";
            continue;
        }

        switch (value.getType()) {
            case ValueType::Int64:
                asString(out, value.getInt64());
            break;
            case ValueType::Double:
                asString(out, value.getDouble());
            break;
            case ValueType::Bool:
                out += value.getBool() ? "true" : "false";
            break;
            case ValueType::String:
                out += value.getString();
            break;
            case ValueType::Duration:
                asString(out, value.getDuration());
            break;
            case ValueType::DateTime:
                asString(out, value.getDateTime());
            break;
            case ValueType::Embedding:
                asString(out, value.getEmbedding());
            break;
            case ValueType::Point:
                asString(out, value.getPoint());
            break;
            case ValueType::List: {
                const ParameterValue::List& list = value.getList();

                out += '[';
                worklist.emplace_back(std::string_view {"]"});

                for (size_t index = list.size(); index > 0; index--) {
                    worklist.emplace_back(&list[index - 1]);
                    if (index > 1) {
                        worklist.emplace_back(std::string_view {", "});
                    }
                }
            }
            break;
            case ValueType::Map: {
                const ParameterValue::Map& map = value.getMap();

                out += '{';
                worklist.emplace_back(std::string_view {"}"});

                for (auto entry = map.rbegin(); entry != map.rend(); entry++) {
                    worklist.emplace_back(&entry->second);
                    worklist.emplace_back(std::string_view {" : "});
                    worklist.emplace_back(std::string_view {entry->first});
                    if (std::next(entry) != map.rend()) {
                        worklist.emplace_back(std::string_view {", "});
                    }
                }
            }
            break;
            default:
                throw TuringException(fmt::format("Unsupported parameter type {}", ValueTypeName::value(value.getType())));
            break;
        }
    }
}

template <typename T>
void writeValue(ShellTable& table, const T& value) {
    std::string out;
    asString(out, value);
    table.addCell(out);
}

struct CellWriter {
    ShellTable& _table;
    size_t _row {0};

    template <typename T>
    void operator()(const ColumnVector<T>* column) {
        writeValue(_table, column->at(_row));
    }

    template <typename T>
    void operator()(const ColumnOptVector<T>* column) {
        writeValue(_table, column->get(_row));
    }

    template <typename T>
    void operator()(const ColumnConst<T>* column) {
        writeValue(_table, column->at(_row));
    }

    template <typename T>
    void operator()(const ColumnConst<std::optional<T>>* column) {
        writeValue(_table, column->get(_row));
    }
};

void writeColumnCell(ShellTable& table, const Column* column, size_t row) {
    CellWriter cell(table, row);

    using Dispatcher = ColumnSingleDispatcher<OutputtedTypes::Allowed,
                                              CellWriter,
                                              OutputtedTypes::Excluded>;

    Dispatcher::dispatch(column, cell);
}

void queryCallback(size_t execCount, const Dataframe* df, ShellTable& table) {
    const size_t rowCount = df->getLogicalRowCount();
    const std::span<const NamedColumn> columns = df->cols();

    if (execCount == 0) {
        // Write header row
        table.startRow();
        for (size_t columnIndex = 0; columnIndex < columns.size(); columnIndex++) {
            const std::string& name = columns[columnIndex].getName();
            if (name.empty()) {
                table.addCell("$" + std::to_string(columnIndex));
            } else {
                table.addCell(name);
            }
        }
    }

    // Write data rows
    for (size_t i = 0; i < rowCount; ++i) {
        table.startRow();
        for (const NamedColumn& namedColumn : columns) {
            writeColumnCell(table, namedColumn.getColumn(), i);
        }
    }
}

namespace {

class TuringShellNLSink : public NLOutputSink {
public:
    TuringShellNLSink(ShellTable& table, size_t& rowCount, bool quiet)
        : _table(table),
        _rowCount(rowCount),
        _quiet(quiet)
    {
    }

    void declareOutput(std::span<const std::string_view> names,
                       std::span<const Column* const> chunks) override {
        if (_quiet || chunks.empty()) {
            return;
        }

        _table.startRow();
        for (size_t columnIndex = 0; columnIndex < chunks.size(); columnIndex++) {
            const bool isNamed = columnIndex < names.size() && !names[columnIndex].empty();
            if (isNamed) {
                _table.addCell(names[columnIndex]);
            } else {
                _table.addCell("$" + std::to_string(columnIndex));
            }
        }
    }

    void appendChunks(std::span<const Column* const> chunks, size_t offset, size_t rowCount) override {
        _rowCount += rowCount;

        if (_quiet) {
            return;
        }

        for (size_t rowIndex = offset; rowIndex < offset + rowCount; rowIndex++) {
            _table.startRow();
            for (const Column* column : chunks) {
                writeColumnCell(_table, column, rowIndex);
            }
        }
    }

private:
    ShellTable& _table;
    size_t& _rowCount;
    bool _quiet {false};
};

// The first cell of what RETURN (<expression>) AS value gave, and its row count, which
// the caller requires to be one. The local run feeds it as a sink, the remote run from
// the dataframe it receives.
class ParameterEvaluation : public NLOutputSink {
public:
    explicit ParameterEvaluation(ParameterValue& value)
        : _value(value)
    {
    }

    size_t getRowCount() const { return _rowCount; }
    const std::string& getError() const { return _error; }

    void appendChunks(std::span<const Column* const> chunks, size_t offset, size_t rowCount) override {
        take(chunks, offset, rowCount);
    }

    void take(std::span<const Column* const> columns, size_t offset, size_t rows);

private:
    ParameterValue& _value;
    size_t _rowCount {0};
    std::string _error;
};

void ParameterEvaluation::take(std::span<const Column* const> columns, size_t offset, size_t rows) {
    const bool readsTheFirstRow = _rowCount == 0 && rows > 0 && !columns.empty();
    if (readsTheFirstRow) {
        try {
            readParameterValue(columns.front(), offset, _value);
        } catch (const TuringException& error) {
            _error = error.what();
        }
    }

    _rowCount += rows;
}

// The text must parse as one whole expression on its own, so the parentheses the shell
// wraps around it below cannot be closed from inside it; @param endOffset is where the
// expression ends, ahead of any semicolon or comment the line carries after it
bool isOneExpression(const std::string& text, const ProcedureManager* procedures, std::string& error, size_t& endOffset) {
    CypherAST ast(procedures, text);

    try {
        CypherParser parser(&ast);
        parser.parseExpression(text, endOffset);
    } catch (const TuringException& e) {
        error = e.what();
        return false;
    }

    return true;
}

}

// Cleans double-escaped characters to single-escaped characters
void TuringShell::formatMessage(std::string& msg) {
    const std::regex newLine(R"(\\n)");
    const std::regex tab(R"(\\t)");
    const std::regex quotes(R"(\\")");
    const std::regex backSlash(R"(\\\\)");
    const std::regex forwardSlash(R"(\\/)");
    msg = std::regex_replace(msg, newLine, "\n");
    msg = std::regex_replace(msg, tab, "\t");
    msg = std::regex_replace(msg, quotes, "\"");
    msg = std::regex_replace(msg, backSlash, "\\");
    msg = std::regex_replace(msg, forwardSlash, "/");
}

void TuringShell::processLine(std::string& line) {
    {
        std::string profilerOutput;
        Profiler::dumpAndClear(profilerOutput);
        if (!profilerOutput.empty()) {
            fmt::print("{}\n", profilerOutput);
        }
    }

    // Remove leading whitespace
    trim(line);

    if (processParameterCommand(line)) {
        return;
    }

    // Check if it is a local command
    const auto cmdName = getFirstWord(line);
    const auto localCmdIt = _localCommands.find(cmdName);
    if (localCmdIt != _localCommands.end()) {
        Command::Words words;
        extractWords(words, line);

        line.clear();
        localCmdIt->second._func(words, *this, line);

        if (line.empty()) {
            return;
        }
    }

    // Execute query
    ShellTable table;
    size_t rowCount = 0;

    QueryStatus res;
    Milliseconds remoteQueryTime {0};
    if (_remoteConnected) {
        size_t execCount = 0;

        auto shellOutPutCallBack = [&table, &execCount, &rowCount, this](const Dataframe* df) -> void {
            rowCount += df->getLogicalRowCount();

            if (_quiet) {
                return;
            }

            queryCallback(execCount++, df, table);
        };

        try {
            const TimePoint start = Clock::now();
            res = _client.sendQuery(line, shellOutPutCallBack, &_parameters);
            const TimePoint end = Clock::now();

            remoteQueryTime = end - start;

        } catch (const TuringException& e) {
            spdlog::error("Remote query failed: {}", e.what());
            disconnectRemote();
        }

    } else {
        TuringShellNLSink sink(table, rowCount, _quiet);
        const QueryState state(_graphName, _mem, &_compilerContext, &_turingDB.getDefaultQueryConfig(), &sink, _hash, _changeID, &_parameters);
        res = _turingDB.query(line, state);
    }

    checkShellContext();

    if (_mem) {
        _mem->clear();
    }

    if (!res.isOk()) {
        reportQueryStatus(res);
        return;
    }

    if (!_quiet) {
        table.print(std::cout);
        std::cout << "\n";
    }

    {
        std::string profilerOutput;
        Profiler::dumpAndClear(profilerOutput);
        if (!profilerOutput.empty()) {
            fmt::print("{}\n", profilerOutput);
        }
    }

    std::cout << "Query returned " << rowCount << " rows.\n";
    std::cout << "Query executed in " << res.getTotalTime().count() << " ms.\n";

    if (_remoteConnected) {
        std::cout << "Remote query executed in " << remoteQueryTime.count() << " ms.\n";
    }
}

bool TuringShell::processParameterCommand(const std::string& line) {
    constexpr std::string_view PARAM_COMMAND = ":param";

    if (getFirstWord(line) == PARAM_COMMAND) {
        setParameter(std::string_view(line).substr(PARAM_COMMAND.size()));
        return true;
    } else if (isShowParametersCommand(line)) {
        printParameters();
        return true;
    }

    return false;
}

void TuringShell::setParameter(std::string_view arguments) {
    constexpr std::string_view ARROW = "=>";
    constexpr std::string_view USAGE = "Usage: :param <name> => <cypher expression>, or :param clear";

    std::string trimmed(arguments);
    trim(trimmed);

    if (trimmed == "clear") {
        _parameters.clear();
        return;
    }

    const size_t arrowPos = trimmed.find(ARROW);
    if (arrowPos == std::string::npos) {
        spdlog::error("{}", USAGE);
        return;
    }

    std::string name = trimmed.substr(0, arrowPos);
    name.erase(name.find_last_not_of(whiteChars) + 1);

    if (!isParameterName(name)) {
        spdlog::error("Invalid parameter name '{}'. {}", name, USAGE);
        return;
    }

    const std::string text = trimmed.substr(arrowPos + ARROW.size());
    if (text.find_first_not_of(whiteChars) == std::string::npos) {
        spdlog::error("No expression for parameter {}. {}", name, USAGE);
        return;
    }

    std::string parseError;
    size_t endOffset = 0;
    {
        SystemAccessor system = _turingDB.getSystemManager().accessShared();
        if (!isOneExpression(text, system.getProcedures(), parseError, endOffset)) {
            formatMessage(parseError);
            spdlog::error("{}: {}", QueryStatusDescription::value(QueryStatus::Status::PARSE_ERROR), parseError);
            return;
        }
    }

    ParameterValue value;
    if (evaluateParameter(fmt::format("RETURN (\n{}\n) AS value", text.substr(0, endOffset)), value)) {
        _parameters.set(name, value);
    }
}

bool TuringShell::evaluateParameter(const std::string& query, ParameterValue& value) {
    ParameterEvaluation evaluation(value);
    QueryStatus status;

    if (_remoteConnected) {
        const auto takeDataframe = [&evaluation](const Dataframe* dataframe) {
            std::vector<const Column*> columns;
            for (const NamedColumn& namedColumn : dataframe->cols()) {
                columns.push_back(namedColumn.getColumn());
            }

            evaluation.take(columns, 0, dataframe->getLogicalRowCount());
        };

        try {
            status = _client.sendQuery(query, takeDataframe, &_parameters);
        } catch (const TuringException& e) {
            spdlog::error("Remote query failed: {}", e.what());
            disconnectRemote();
            return false;
        }
    } else {
        const QueryState state(_graphName, _mem, &_compilerContext, &_turingDB.getDefaultQueryConfig(), &evaluation, _hash, _changeID, &_parameters);
        status = _turingDB.query(query, state);
    }

    if (_mem) {
        _mem->clear();
    }

    if (!status.isOk()) {
        reportQueryStatus(status);
        return false;
    } else if (!evaluation.getError().empty()) {
        spdlog::error("{}", evaluation.getError());
        return false;
    } else if (evaluation.getRowCount() != 1) {
        spdlog::error("A parameter takes one value, and the expression gave {} rows", evaluation.getRowCount());
        return false;
    }

    return true;
}

void TuringShell::reportQueryStatus(const QueryStatus& status) {
    if (status.hasErrorMessage()) {
        std::string errorMessage = status.getError();
        formatMessage(errorMessage);
        spdlog::error("{}: {}", QueryStatusDescription::value(status.getStatus()), errorMessage);
    } else {
        spdlog::error("{}", QueryStatusDescription::value(status.getStatus()));
    }
}

void TuringShell::printParameters() const {
    using Entry = ParameterMap::Values::value_type;

    const ParameterMap::Values& values = _parameters.getValues();

    std::vector<const Entry*> entries;
    entries.reserve(values.size());
    for (const Entry& entry : values) {
        entries.push_back(&entry);
    }

    std::sort(entries.begin(), entries.end(), [](const Entry* lhs, const Entry* rhs) { return lhs->first < rhs->first; });

    ShellTable table;
    table.startRow();
    table.addCell("name");
    table.addCell("type");
    table.addCell("value");

    for (const Entry* entry : entries) {
        const ParameterValue& value = entry->second;

        table.startRow();
        table.addCell(entry->first);
        table.addCell(value.getTypeName());

        std::string valueText;
        asString(valueText, value);
        table.addCell(valueText);
    }

    table.print(std::cout);
    std::cout << "\n";
}

bool TuringShell::setGraphName(const std::string& graphName) {
    if (_remoteConnected) {
        _client.setGraphName(graphName);
        _client.setCommitHash(CommitHash::head());
        return true;
    }

    SystemAccessor system = _turingDB.getSystemManager().accessShared();
    if (system.getGraph(graphName) == nullptr) {
        return false;
    }

    _hash = CommitHash::head();
    _graphName = graphName;
    return true;
}

bool TuringShell::setChangeID(ChangeID changeID) {
    _hash = CommitHash::head();

    if (_remoteConnected) {
        _client.setChangeID(changeID);
        _client.setCommitHash(CommitHash::head());
        return true;
    }

    SystemAccessor system = _turingDB.getSystemManager().accessShared();
    auto tx = system.openTransaction(_graphName, _hash, changeID);
    if (!tx) {
        spdlog::error("Can not checkout change: {}", tx.error().fmtMessage());
        return false;
    }

    if (!tx->isValid()) {
        spdlog::error("Can not checkout change");
        return false;
    }

    _changeID = changeID;
    return true;
}

bool TuringShell::setCommitHash(CommitHash hash) {
    if (_remoteConnected) {
        _client.setCommitHash(hash);
        return true;
    }

    SystemAccessor system = _turingDB.getSystemManager().accessUnique();
    auto tx = system.openTransaction(_graphName, hash, _changeID);

    if (!tx) {
        if (tx.error().getType() == ChangeErrorType::COMMIT_NOT_LOADED) {
            // Commit exists but isn't hydrated — load it now
            spdlog::info("Loading commit {}...", hash);
            auto loadRes = system.loadCommit(_graphName, hash);
            if (!loadRes) {
                spdlog::error("Failed to load commit: {}", loadRes.error().fmtMessage());
                return false;
            }
            // Re-open transaction after loading
            tx = system.openTransaction(_graphName, hash, _changeID);
        }

        if (!tx) {
            spdlog::error("Can not switch commit: {}", tx.error().fmtMessage());
            return false;
        }
    }

    if (!tx->isValid()) {
        spdlog::error("Can not switch commit");
        return false;
    }

    _hash = hash;
    return true;
}

void TuringShell::printHelp() const {
    for (const auto& entry : _localCommands) {
        std::cout << entry.first << "\n";
    }

    std::cout << "\n";
}

void TuringShell::stop() {
    _running.store(false);

    const char byte = 0;
    [[maybe_unused]] const ssize_t written = ::write(_stopPipe[1], &byte, 1);
}

bool TuringShell::waitForInput() {
    pollfd fds[2] {
        {STDIN_FILENO, POLLIN, 0},
        {_stopPipe[0], POLLIN, 0},
    };

    int ready = ::poll(fds, 2, -1);
    while (ready < 0 && errno == EINTR) {
        ready = ::poll(fds, 2, -1);
    }

    const bool stopRequested = (fds[1].revents & POLLIN) != 0;
    return !stopRequested;
}

void TuringShell::connectRemote(const std::string& address, const std::string& port) {
    _client.disconnect();
    _client.setRemoteAddress(address);
    _client.setRemotePort(port);
    _client.setGraphName(_graphName);
    _client.setCommitHash(_hash);
    _client.setChangeID(_changeID);
    _client.connect();

    _remoteAddress = address;
    _remotePort = port;
    _remoteConnected = true;
}

void TuringShell::disconnectRemote() {
    _client.disconnect();
    _remoteAddress.clear();
    _remotePort.clear();
    _remoteConnected = false;
}

void TuringShell::checkShellContext() {
    const Graph* graph = nullptr;
    {
        SystemAccessor system = _turingDB.getSystemManager().accessShared();
        graph = system.getGraph(_graphName);
    }

    if (graph == nullptr) {
        fmt::print("Graph '{}' does not exist anymore, switching back to default graph\n", _graphName);
        setGraphName("default");
        return;
    }

    if (_changeID == ChangeID::head()) {
        const FrozenCommitTx transaction = graph->openTransaction(_hash);
        if (transaction.isValid()) {
            return;
        }
    }

    Change* change = nullptr;
    {
        SystemAccessor system = _turingDB.getSystemManager().accessShared();
        const auto res = system.getChange(graph, _changeID);
        if (res) {
            change = res.value();
        }
    }

    if (change == nullptr) {
        fmt::print("Change '{}' does not exist anymore, switching back to head\n", _changeID);
        setChangeID(ChangeID::head());
        return;
    }

    if (auto tx = change->openWriteTransaction(); tx.isValid()) {
        return;
    }

    fmt::print("No commit matches hash {}, switching back to head\n", _hash);
    setCommitHash(CommitHash::head());
}
