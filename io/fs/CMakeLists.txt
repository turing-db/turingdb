set(fs_sources DataDir.cpp
               File.cpp
               FileInfo.cpp
               FileResult.cpp
               FileTransfer.cpp
               FileRegion.cpp
               FileReader.cpp
               FilePageReader.cpp
               FilePageWriter.cpp
               Path.cpp)

add_library(turing_db_io_fs_s STATIC ${fs_sources})

target_link_libraries(turing_db_io_fs_s PRIVATE turing_common_s)

target_include_directories(turing_db_io_fs_s PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
