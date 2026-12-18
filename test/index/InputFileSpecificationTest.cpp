// Copyright 2024 - 2026 The QLever Authors, in particular:
//
// 2024 - 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR

// UFR = University of Freiburg, Chair of Algorithms and Data Structures

// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#include <gmock/gmock.h>

#include <boost/asio/thread_pool.hpp>
#include <fstream>

#include "../util/GTestHelpers.h"
#include "backports/filesystem.h"
#include "index/InputFileSpecification.h"
#include "parser/AsyncBlockSource.h"
#include "util/memorySize/MemorySize.h"

using namespace qlever;
using namespace testing;
using namespace ad_utility::memory_literals;

namespace {
// Minimal concrete `AsyncBlockSource` for use in factory-based tests.
struct DummyAsyncBlockSource : qlever::parser::BlockingBlockSource {
  explicit DummyAsyncBlockSource(boost::asio::any_io_executor exec,
                                 ad_utility::MemorySize blocksize)
      : BlockingBlockSource{exec, blocksize} {}

 protected:
  std::optional<qlever::parser::ByteBlock> getNextBlockImpl() override {
    return std::nullopt;
  }
};
}  // namespace

// _____________________________________________________________________________
TEST(InputFileSpecification, FilenameSource) {
  InputFileSpecification spec{"file.ttl", Filetype::Turtle, std::nullopt};
  EXPECT_EQ(spec.filename(), "file.ttl");
  EXPECT_EQ(spec.filetype_, Filetype::Turtle);
  EXPECT_EQ(spec.defaultGraph_, std::nullopt);
  EXPECT_FALSE(spec.parseInParallel_);
  EXPECT_FALSE(spec.parseInParallelSetExplicitly_);
}

// _____________________________________________________________________________
TEST(InputFileSpecification, FactorySource) {
  auto factory = [](boost::asio::any_io_executor exec,
                    ad_utility::MemorySize blocksize, std::string_view)
      -> std::unique_ptr<qlever::parser::AsyncBlockSource> {
    return std::make_unique<DummyAsyncBlockSource>(exec, blocksize);
  };
  InputFileSpecification spec{
      InputFileSpecification::BufferFactoryAndDescription{factory, "my-stream"},
      Filetype::NQuad, std::string{"myGraph"}};
  EXPECT_EQ(spec.filename(), "my-stream");
  EXPECT_EQ(spec.filetype_, Filetype::NQuad);
  EXPECT_EQ(spec.defaultGraph_, "myGraph");
}

// _____________________________________________________________________________
TEST(InputFileSpecification, FiletypeFromMediaType) {
  using enum ad_utility::MediaType;
  EXPECT_EQ(filetypeFromMediaType(turtle), Filetype::Turtle);
  EXPECT_EQ(filetypeFromMediaType(ntriples), Filetype::Turtle);
  EXPECT_EQ(filetypeFromMediaType(nquads), Filetype::NQuad);
  EXPECT_EQ(filetypeFromMediaType(json), std::nullopt);
}

// _____________________________________________________________________________
TEST(InputFileSpecification, MakeAsyncBlockSourceFileBased) {
  ql::filesystem::path tmpFile =
      ql::filesystem::temp_directory_path() / "qlever_ifs_test.ttl";
  std::ofstream{tmpFile.string()} << "<s> <p> <o> .\n";

  boost::asio::thread_pool pool{1};
  InputFileSpecification spec{tmpFile.string(), Filetype::Turtle, std::nullopt};
  auto src = spec.makeAsyncBlockSource(pool.get_executor(), 1024_B);
  EXPECT_NE(src, nullptr);
  EXPECT_NE(dynamic_cast<qlever::parser::FileBlockSource*>(src.get()), nullptr);

  ql::filesystem::remove(tmpFile);
}

// _____________________________________________________________________________
TEST(InputFileSpecification, MakeAsyncBlockSourceFactoryBased) {
  bool called = false;
  ad_utility::MemorySize receivedBlocksize{};
  std::string receivedDescription;

  auto factory = [&](boost::asio::any_io_executor exec,
                     ad_utility::MemorySize blocksize, std::string_view desc)
      -> std::unique_ptr<qlever::parser::AsyncBlockSource> {
    called = true;
    receivedBlocksize = blocksize;
    receivedDescription = desc;
    return std::make_unique<DummyAsyncBlockSource>(exec, blocksize);
  };
  InputFileSpecification spec{
      InputFileSpecification::BufferFactoryAndDescription{factory, "my-desc"},
      Filetype::Turtle, std::nullopt};

  boost::asio::thread_pool pool{1};
  auto src = spec.makeAsyncBlockSource(pool.get_executor(), 4096_B);
  EXPECT_TRUE(called);
  EXPECT_EQ(receivedBlocksize, 4096_B);
  EXPECT_EQ(receivedDescription, "my-desc");
  EXPECT_NE(src, nullptr);
}

// Test that `fileIriFromPath` creates the `file:` IRI of an absolute or
// relative path, and percent-encodes all characters that are not allowed in
// the path of an IRI, as well as all non-ASCII characters. In the reduced
// feature set for C++17, it throws.
TEST(InputFileSpecification, FileIriFromPath) {
#ifdef QLEVER_REDUCED_FEATURE_SET_FOR_CPP17
  AD_EXPECT_THROW_WITH_MESSAGE(fileIriFromPath("/data/a.ttl"),
                               ::testing::HasSubstr("not supported"));
#else
  // Characters that are allowed in the path of an IRI are kept.
  EXPECT_EQ(fileIriFromPath("/data/a.ttl"), "file:///data/a.ttl");
  EXPECT_EQ(fileIriFromPath("/a/b:c@d!$&'()*+,;=~-._/e"),
            "file:///a/b:c@d!$&'()*+,;=~-._/e");

  // All other characters are percent-encoded.
  EXPECT_EQ(fileIriFromPath("/data/my file%.ttl"),
            "file:///data/my%20file%25.ttl");
  EXPECT_EQ(fileIriFromPath("/data/é#?<>.ttl"),
            "file:///data/%C3%A9%23%3F%3C%3E.ttl");

  // A relative path is made absolute.
  auto cwd = ql::filesystem::current_path();
  auto expected = fileIriFromPath((cwd / "a.ttl").string());
  EXPECT_EQ(fileIriFromPath("a.ttl"), expected);

  // `.` and `..` segments are removed.
  EXPECT_EQ(fileIriFromPath("./a.ttl"), expected);
  EXPECT_EQ(fileIriFromPath(
                (ql::filesystem::path{".."} / cwd.filename() / "." / "a.ttl")
                    .string()),
            expected);
  EXPECT_EQ(fileIriFromPath("/data/./b/../a.ttl"), "file:///data/a.ttl");
#endif
}
