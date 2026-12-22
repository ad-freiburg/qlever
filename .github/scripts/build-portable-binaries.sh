#!/usr/bin/env bash
# Build portable Linux binaries of `qlever-index`, `qlever-server`, and
# `qlever-upgrade-index`, whose only dynamic dependency is glibc (libc, libm, ld-linux, vdso). All other
# libraries — Boost, ICU (including its Unicode data), OpenSSL, zstd, zlib,
# bzip2, jemalloc, libstdc++, libgcc — are linked statically. Such
# binaries run on any Linux distribution and architecture-matching machine
# whose glibc is at least as new as the one of the build machine (glibc is
# backward compatible), which is why the CI builds them on the oldest
# supported Ubuntu LTS.
#
# Works on x86_64 and aarch64 alike (all paths are derived from the compiler).
#
# Prerequisites: cmake >= 3.27, gcc, conan 2.x, libjemalloc-dev.
#
# Usage: build-portable-binaries.sh [<build-dir>]
# (default: build-portable; a relative path is taken relative to the repo)
set -euo pipefail

REPO_DIR="$(cd "$(dirname "$0")/../.." && pwd)"
case "${1:-build-portable}" in
    /*) BUILD_DIR="$1" ;;
    *) BUILD_DIR="$REPO_DIR/${1:-build-portable}" ;;
esac
STATIC_LIBS="$BUILD_DIR/static-libs"
DIST_DIR="$BUILD_DIR/dist"
NUM_THREADS=$(nproc)

# The binaries that are built, checked, and shipped.
BINARIES=(qlever-index qlever-server qlever-upgrade-index)

# The compiler can be overridden via the usual `CC`/`CXX` environment
# variables (the CI sets them, because the default gcc 11 of Ubuntu 22.04
# crashes with an internal compiler error on QLever's C++20 code).
GCC="${CC:-gcc}"

# Link-time optimization (see `QLEVER_ENABLE_LTO` in `CMakeLists.txt`). The CI
# sets it only for the binaries published from `master`.
QLEVER_ENABLE_LTO="${QLEVER_ENABLE_LTO:-false}"

# A directory that contains ONLY static archives and is put first in the
# linker search path. This forces `-ljemalloc`/`-lstdc++` to resolve
# to the `.a` instead of the `.so`. This is needed because an explicit
# `-lstdc++` (injected by conan's package configs) bypasses
# `-static-libstdc++`, and because QLever's CMake links jemalloc by name.
mkdir -p "$STATIC_LIBS"
MULTIARCH_LIBDIR="/usr/lib/$($GCC -print-multiarch)"
# Fail early with a clear message if an archive is missing (`gcc
# -print-file-name` returns the bare name in that case, which would otherwise
# become a dangling symlink and a confusing linker error much later).
link_static_lib() {
    local source="$1" name="$2"
    if [ ! -f "$source" ]; then
        echo "ERROR: static library $name not found (looked at $source)"
        exit 1
    fi
    ln -sf "$source" "$STATIC_LIBS/$name"
}
link_static_lib "$MULTIARCH_LIBDIR/libjemalloc.a" libjemalloc.a
link_static_lib "$($GCC -print-file-name=libstdc++.a)" libstdc++.a

# Build the third-party libraries as static libraries via conan (using the
# repo's `conanfile.txt`; all used recipes default to static). The option
# `data_packaging=static` compiles ICU's ~30 MB Unicode data into
# `libicudata.a` — without it, that file is a stub and the binaries fail at
# runtime with `U_FILE_ACCESS_ERROR`.
# Always re-detect, so that the profile picks up the compiler from `CC`.
conan profile detect --force
mkdir -p "$BUILD_DIR"
cd "$BUILD_DIR"
conan install "$REPO_DIR" -pr:b=default -of=. \
    -o 'icu/*:data_packaging=static' --build=missing

# `-DCOMPILER_SUPPORTS_MARCH_NATIVE=FALSE` prevents fsst from compiling with
# `-march=native`. Otherwise, the binaries use the instruction set of the build
# machine (for example, AVX-512) and crash with "Illegal instruction" on
# machines without it.
cmake -B "$BUILD_DIR" -S "$REPO_DIR" \
    -DCMAKE_BUILD_TYPE=Release \
    -DLOGLEVEL=INFO \
    -DCMAKE_TOOLCHAIN_FILE="$BUILD_DIR/conan_toolchain.cmake" \
    -DCMAKE_POLICY_DEFAULT_CMP0091=NEW \
    -DRUN_EXPENSIVE_TESTS=false \
    -DCOMPILER_SUPPORTS_MARCH_NATIVE=FALSE \
    -DJEMALLOC_MANUALLY_INSTALLED=True \
    -DQLEVER_ENABLE_LTO="$QLEVER_ENABLE_LTO" \
    -DCMAKE_EXE_LINKER_FLAGS="-static-libstdc++ -static-libgcc -L$STATIC_LIBS"

cmake --build "$BUILD_DIR" --target "${BINARIES[@]}" -- -j "$NUM_THREADS"

# Check that nothing but glibc is linked dynamically (libpthread, libdl,
# librt, and libresolv are part of glibc and may appear as separate
# libraries, depending on the glibc version).
for binary in "${BINARIES[@]}"; do
    # Capture first: a failing `ldd` inside the `if` condition would otherwise
    # silently pass the check.
    dependencies=$(ldd "$BUILD_DIR/$binary")
    if grep -vE 'linux-vdso|ld-linux|lib(c|m|pthread|dl|rt|resolv)\.so' \
            <<< "$dependencies"; then
        echo "ERROR: $binary has dynamic dependencies beyond glibc (see above)"
        exit 1
    fi
done

# The stripped binaries are the artifacts; keep the unstripped ones around
# for debugging.
mkdir -p "$DIST_DIR"
for binary in "${BINARIES[@]}"; do
    cp "$BUILD_DIR/$binary" "$DIST_DIR/$binary"
    strip "$DIST_DIR/$binary"
done

"$REPO_DIR/.github/scripts/smoke-test-portable-binaries.sh" "$DIST_DIR" "$BUILD_DIR/smoke-test"

echo "Portable binaries built, checked, and smoke-tested successfully:"
ls -la "$DIST_DIR"
