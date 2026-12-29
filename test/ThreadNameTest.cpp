// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gtest/gtest.h>

#include <string>

#include "util/ThreadName.h"
#include "util/jthread.h"

using namespace ad_utility;

// Test that only the name, but not the suffix is shortened.
TEST(ThreadName, makeThreadName) {
  EXPECT_EQ(makeThreadName("pool", "-3"), "pool-3");
  EXPECT_EQ(makeThreadName("0123456789abc", "-3"), "0123456789abc-3");
  EXPECT_EQ(makeThreadName("0123456789abcdef", "-12"), "0123456789ab-12");
  EXPECT_EQ(makeThreadName("pool", "0123456789abcdef"), "0123456789abcde");
}

// Test that the name of a thread can be set and read, that long names are
// truncated, and that other threads are not affected.
TEST(ThreadName, setAndGet) {
  std::string nameOfMainThread = getNameOfCurrentThread();
  std::string shortName;
  std::string longName;
  JThread{[&shortName, &longName]() {
    setNameOfCurrentThread("short");
    shortName = getNameOfCurrentThread();
    setNameOfCurrentThread("0123456789abcdefgh");
    longName = getNameOfCurrentThread();
  }}.join();
  EXPECT_EQ(shortName, threadNamesAreSupported ? "short" : "");
  EXPECT_EQ(longName, threadNamesAreSupported ? "0123456789abcde" : "");
  EXPECT_EQ(getNameOfCurrentThread(), nameOfMainThread);
}
