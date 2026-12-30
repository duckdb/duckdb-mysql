include_directories(include)

add_subdirectory(dbconnector)
add_subdirectory(storage)

add_library(
  mysql_ext_library OBJECT
  mysql_connection.cpp
  mysql_extension.cpp
  mysql_field.cpp
  mysql_filter_pushdown.cpp
  mysql_parameter.cpp
  mysql_result.cpp
  mysql_scanner.cpp
  mysql_sql_translator.cpp
  mysql_sql_writer.cpp
  mysql_storage.cpp
  mysql_types.cpp
  mysql_utils.cpp
  mysql_version.cpp)

set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:mysql_ext_library>
    PARENT_SCOPE)
