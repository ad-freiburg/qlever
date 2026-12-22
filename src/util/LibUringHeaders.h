// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_UTIL_LIBURINGHEADERS_H
#define QLEVER_SRC_UTIL_LIBURINGHEADERS_H

// The header of `liburing`, if QLever is built with io_uring support (see
// `QLEVER_HAS_IO_URING` in the top-level `CMakeLists.txt`). Include this header
// instead of `<liburing.h>` directly, because of the following landmine:
//
// `liburing.h` pulls in the kernel header `<linux/fs.h>`, which defines a macro
// `BLOCK_SIZE`. That is a very common identifier, and a macro of that name
// breaks every header that later declares something with that name (for
// example `boost/sort/common/util/circular_buffer.hpp`, which is pulled in by
// `util/blockSort/BoostSortHeaders.h`). QLever does not use the macro, so we
// simply get rid of it again.
#ifdef QLEVER_HAS_IO_URING
#include <liburing.h>
#undef BLOCK_SIZE
#endif

#endif  // QLEVER_SRC_UTIL_LIBURINGHEADERS_H
