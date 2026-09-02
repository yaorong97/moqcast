cmake_minimum_required(VERSION 3.22.1)
project(moqcast_android_jni)

add_library(moqcast_android_jni SHARED moqcast_android_ffi.cpp)
target_include_directories(moqcast_android_jni PRIVATE .)

# The Rust cdylib is built separately for each Android ABI and copied into
# apps/android/sdk/src/main/jniLibs/<abi>/ as libmoqcast_android_ffi.so.
add_library(moqcast_android_ffi SHARED IMPORTED)
set_target_properties(moqcast_android_ffi PROPERTIES
  IMPORTED_LOCATION "${CMAKE_SOURCE_DIR}/../jniLibs/${ANDROID_ABI}/libmoqcast_android_ffi.so")
target_link_libraries(moqcast_android_jni moqcast_android_ffi log)
