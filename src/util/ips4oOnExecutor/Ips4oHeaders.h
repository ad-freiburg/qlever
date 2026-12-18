// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.
#ifndef QLEVER_SRC_UTIL_IPS4OONEXECUTOR_IPS4OHEADERS_H
#define QLEVER_SRC_UTIL_IPS4OONEXECUTOR_IPS4OHEADERS_H

// Include IPS⁴o (https://github.com/ips4o/ips4o, see the `qlever_ips4o` target
// in the top-level `CMakeLists.txt`). Its parallel algorithms are only
// compiled if `_REENTRANT` is defined, which `-pthread` does on Linux, but not
// on every platform.
//
// NOTE: IPS⁴o includes `<tbb/concurrent_queue.h>`, which is the header in
// `tbbShim/` (see there), and not the one of TBB.
#ifndef _REENTRANT
#define _REENTRANT 1
#endif
#include <ips4o.hpp>

#endif  // QLEVER_SRC_UTIL_IPS4OONEXECUTOR_IPS4OHEADERS_H
