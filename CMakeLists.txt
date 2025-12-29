cmake_minimum_required(VERSION 3.21)

project(prediction LANGUAGES CXX)

set(CMAKE_FIND_PACKAGE_PREFER_CONFIG ON)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

add_executable(prediction
  src/main.cpp
  src/config.cpp
  src/deribit_ws_client.cpp
  src/gamma_client.cpp
  src/ws_market_client.cpp
)

target_include_directories(prediction PRIVATE src)

if (MSVC)
  target_compile_options(prediction PRIVATE /W4 /permissive-)
  target_compile_definitions(prediction PRIVATE _WIN32_WINNT=0x0A00)
else()
  target_compile_options(prediction PRIVATE -Wall -Wextra -Wpedantic)
endif()

find_package(OpenSSL REQUIRED)
find_package(boost_system CONFIG REQUIRED)
find_package(boost_asio CONFIG REQUIRED)
find_package(boost_beast CONFIG REQUIRED)
find_package(nlohmann_json CONFIG REQUIRED)

target_link_libraries(prediction PRIVATE
  Boost::system
  Boost::asio
  Boost::beast
  OpenSSL::SSL
  OpenSSL::Crypto
  nlohmann_json::nlohmann_json
)

if (WIN32)
  target_link_libraries(prediction PRIVATE Crypt32)
endif()
