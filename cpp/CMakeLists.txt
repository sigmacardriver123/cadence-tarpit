cmake_minimum_required(VERSION 3.16)
project(sentinel CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

add_executable(sentinel main.cpp telemetry.hpp)
target_link_libraries(sentinel PRIVATE ws2_32)
if (MSVC)
  target_compile_options(sentinel PRIVATE /W4 /permissive-)
else()
  target_compile_options(sentinel PRIVATE -Wall -Wextra)
endif()
