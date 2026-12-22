// Copyright 2018 - 2023, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Authors : 2018      Florian Kramer (florian.kramer@mail.uni-freiburg.de)
//           2022-     Johannes Kalmbach(kalmbach@cs.uni-freiburg.de)
//
// Copyright 2025, Bayerische Motoren Werke Aktiengesellschaft (BMW AG)

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <array>
#include <string>
#include <type_traits>
#include <vector>

#include "./util/AllocatorTestHelpers.h"
#include "./util/GTestHelpers.h"
#include "./util/IdTableHelpers.h"
#include "./util/IdTestHelpers.h"
#include "engine/idTable/IdTable.h"
#include "engine/idTable/splitLayout/IdColumnVector.h"
#include "global/Id.h"
#include "util/CompilerWarnings.h"
#include "util/Forward.h"
#include "util/TypeIdentity.h"

using namespace ad_utility::testing;
using ad_utility::use_type_identity::ti;
namespace {
auto V = ad_utility::testing::VocabId;

// An `IdTable` whose columns have the split layout (two arrays per column). The
// split columns also work with the legacy `Id`, so all the tests that run for
// this type test the split columns without `USE_SPLIT_LAYOUT`.
using SplitColumnIdTable = columnBasedIdTable::IdTable<
    Id, 0,
    columnBasedIdTable::splitLayout::IdColumnVector<detail::DefaultAllocator>>;

// A storage type that only differs from a plain `std::vector` in that it has an
// additional constructor that takes (and ignores) the arguments that the old
// disk-based `BufferedVector` used to need (a threshold and a filename). It is
// used to test that the `IdTable` works with a column storage type that is not
// exactly `std::vector`, and that needs constructor arguments.
template <typename T>
struct VectorWithExtraConstructor : public std::vector<T> {
  using std::vector<T>::vector;
  VectorWithExtraConstructor(size_t, std::string) {}
};
}  // namespace

// This unit tests is part of the documentation of the `IdTable` class. It
// demonstrates the correct usage of the proxy references that
// are returned by the `IdTable` when calling `operator[]` or when dereferencing
// an iterator.
TEST(IdTable, DocumentationOfIteratorUsage) {
  IdTable t{2, makeAllocator()};
  t.push_back({V(42), V(43)});

  // The following read-only calls use the proxy object and do not copy
  // the rows (The right hand side of the `ASSERT_EQ` calls has the type
  // `IdTable::row_reference_restricted`. The table is not changed, as there is
  // no write access.
  ASSERT_EQ(V(42), t[0][0]);
  ASSERT_EQ(V(42), t.at(0)[0]);
  ASSERT_EQ(V(42), t(0, 0));
  ASSERT_EQ(V(42), (*t.begin())[0]);

  // Writing to the table directly via a temporary proxy reference is ok, as
  // the syntax of all the following calls indicates that the table should
  // be changed.
  t[0][0] = V(5);
  ASSERT_EQ(V(5), t(0, 0));
  t(0, 0) = V(6);
  ASSERT_EQ(V(6), t(0, 0));
  (*t.begin())[0] = V(4);
  ASSERT_EQ(V(4), t(0, 0));

  // The following examples also mutate the `IdTable` which is again expected,
  // because we explicitly bind to a reference:
  {
    IdTable::row_reference ref = t[0];
    ref[0] = V(12);
    ASSERT_EQ(V(12), t(0, 0));
  }

  // This is the interface that all generic algorithms that work on iterators
  // use. The type of `ref` is also `IdTable::row_reference`.
  {
    std::iterator_traits<IdTable::iterator>::reference ref = *(t.begin());
    ref[0] = V(13);
    ASSERT_EQ(V(13), t(0, 0));
  }

  // The following calls do not change the table, but are also not expected to
  // do so because we explicitly bind to a `value_type`.
  {
    IdTable::row_type row = t[0];  // Explicitly copy/materialize the full row.
    row[0] = V(50);
    // We have changed the copied row, but not the table.
    ASSERT_EQ(V(50), row[0]);
    ASSERT_EQ(V(13), t[0][0]);
  }
  {
    // Exactly the same example, but with `iterator`s and `iterator_traits`.
    std::iterator_traits<IdTable::iterator>::value_type row =
        *t.begin();  // Explicitly copy/materialize the full row.
    row[0] = V(51);
    // We have changed the copied row, but not the table.
    ASSERT_EQ(V(51), row[0]);
    ASSERT_EQ(V(13), t[0][0]);
  }

  // The following examples show the cases where a syntax would lead to
  // unexpected behavior and is therefore disabled.

  {
    auto rowProxy = t[0];
    // x actually is a `row_reference_restricted`. This is unexpected because
    // `auto` typically yields a value type. Reading from the proxy is fine, as
    // read access never does any harm.
    Id id = rowProxy[0];
    ASSERT_EQ(V(13), id);
    // The following syntax would change the table unexpectedly and therefore
    // doesn't compile
    // rowProxy[0] = V(32);  // Would change `t`, but the variable was created
    // via auto!
    // The technical reason is that the `operator[]` returns a `const Id&` even
    // though the `rowProxy` object is not const:
#if false
//#ifdef __GLIBCXX__
    static_assert(std::is_same_v<const Id&, decltype(rowProxy[0])>);
#endif
  }
  {
    // Exactly the same example, but with an iterator.
    auto rowProxy = *t.begin();
    // `rowProxy` actually is a `row_reference_restricted`. This is unexpected
    // because `auto` typically yields a value type. Reading from the proxy is
    // fine, as read access never does any harm.
    Id id = rowProxy[0];
    ASSERT_EQ(V(13), id);
    // The following syntax would change the table unexpectedly and therefore
    // doesn't compile
    // rowProxy[0] = V(32);  // Would change `t`, but the variable was created
    // via auto!
    // The technical reason is that the `operator[]` returns a `const Id&` even
    // though the `rowProxy` object is not const:
#if false
//#ifdef __GLIBCXX__
    static_assert(std::is_same_v<const Id&, decltype(rowProxy[0])>);
#endif
  }

  // The following example demonstrates the remaining loophole how a
  // `row_reference_restricted` variable can still be used to modify the table,
  // but it has a rather "creative" syntax that shouldn't pass any code review.
  {
    auto rowProxy = *t.begin();
    // The write access to an rvalue of type `row_reference_restricted` is
    // allowed. This is necessary to make the above examples like `*t.begin() =
    // V(12)` work. However this syntax (explicitly moving, and then directly
    // writing to the moved object) is not something that should ever be
    // written.
    std::move(rowProxy)[0] = V(4321);
    ASSERT_EQ(V(4321), t(0, 0));
  }
}

// The following test demonstrates the iterator functionality of a single
// row.
TEST(IdTable, rowIterators) {
  using IntTable = columnBasedIdTable::IdTable<int, 0>;
  auto testRow = [](auto row) {
    row[0] = 0;
    row[1] = 1;
    row[2] = 2;
    ASSERT_TRUE(std::is_sorted(row.begin(), row.end()));
    ASSERT_TRUE(std::is_sorted(row.cbegin(), row.cend()));
    ASSERT_TRUE(
        std::is_sorted(std::as_const(row).begin(), std::as_const(row).end()));

    row[0] = 3;
    ASSERT_FALSE(std::is_sorted(row.begin(), row.end()));
    ASSERT_FALSE(std::is_sorted(row.cbegin(), row.cend()));
    ASSERT_FALSE(
        std::is_sorted(std::as_const(row).begin(), std::as_const(row).end()));
    row[0] = 0;
    row[2] = -1;
    ASSERT_FALSE(std::is_sorted(row.begin(), row.end()));
    ASSERT_FALSE(std::is_sorted(row.cbegin(), row.cend()));
    ASSERT_FALSE(
        std::is_sorted(std::as_const(row).begin(), std::as_const(row).end()));

    ql::ranges::sort(row.begin(), row.end());
    ASSERT_EQ(-1, row[0]);
    ASSERT_EQ(0, row[1]);
    ASSERT_EQ(1, row[2]);
  };
  using IntTable = columnBasedIdTable::IdTable<int, 0>;
  testRow(IntTable::row_type{3});

  IntTable table{3};
  table.emplace_back();
  testRow(IntTable::row_reference{table[0]});
  // This shouldn't work
  {
    auto row = table[0];
    table[0][0] = 0;
    table[0][1] = 1;
    table[0][2] = 2;
    ASSERT_TRUE(std::is_sorted(row.begin(), row.end()));
    ASSERT_TRUE(std::is_sorted(row.cbegin(), row.cend()));
    ASSERT_TRUE(
        std::is_sorted(std::as_const(row).begin(), std::as_const(row).end()));

    table[0][0] = 3;
    ASSERT_FALSE(std::is_sorted(row.begin(), row.end()));
    ASSERT_FALSE(std::is_sorted(row.cbegin(), row.cend()));
    ASSERT_FALSE(
        std::is_sorted(std::as_const(row).begin(), std::as_const(row).end()));
    table[0][0] = 0;
    table[0][2] = -1;
    ASSERT_FALSE(std::is_sorted(row.begin(), row.end()));
    ASSERT_FALSE(std::is_sorted(row.cbegin(), row.cend()));
    ASSERT_FALSE(
        std::is_sorted(std::as_const(row).begin(), std::as_const(row).end()));

    // Sorting the proxy type `row_reference_restricted` can
    // only be performed via `std::sort` as follows:
    std::sort(std::move(row).begin(), std::move(row).end());
    // The following calls all would not compile:
    // std::sort(row.begin(), row.end());
    // ql::ranges::sort(row);
    // ql::ranges::sort(std::move(row));
    ASSERT_EQ(-1, row[0]);
    ASSERT_EQ(0, row[1]);
    ASSERT_EQ(1, row[2]);
  }
}

// Run a test case for the following different instantiations of the `IdTable`
// template:
// - The default `IdTable` (stores `Id`s in a `vector<Id, AllocatorWithLimit>`.
// - An `IdTable` that stores plain `int`s in a plain `std::vector`.
// - An `IdTable` that stores `Id`s in a `VectorWithExtraConstructor`.
// Arguments:
// `NumIdTables` - The number of distinct `IdTable` objects that are used inside
//                 the test case
// `test case` -   A lambda that is templated on a specific `IdTable`
// instantiation, and takes one or two arguments. The first argument is a
// function that converts a `size_t` to the `value_type` of the `IdTable`, and
// the second one (if present) is a `std::vector` with `NumIdTables` entries
// that represent the additional arguments that are needed to instantiate an
// `IdTable` (e.g. an allocator or a `VectorWithExtraConstructor`).
template <size_t NumIdTables, typename T>
void runTestForDifferentTypes(T testCase, std::string testCaseName) {
  using Buffer = VectorWithExtraConstructor<Id>;
  using BufferedTable = columnBasedIdTable::IdTable<Id, 0, Buffer>;
  using IntTable = columnBasedIdTable::IdTable<int, 0>;
  // Prepare the vectors of `allocators` and distinct
  // `VectorWithExtraConstructor`s needed for the respective `IdTable` types.
  std::vector<std::decay_t<decltype(makeAllocator())>> allocators;
  std::vector<std::vector<Buffer>> buffers;
  for (size_t i = 0; i < NumIdTables; ++i) {
    buffers.emplace_back();
    // This makes enough room for IdTables of 20 columns.
    for (size_t j = 0; j < 20; ++j) {
      buffers.back().emplace_back(3, testCaseName + std::to_string(i) + "-" +
                                         std::to_string(j) + ".dat");
    }
    allocators.emplace_back(makeAllocator());
  }
  auto splitAllocators = allocators;
  testCase(ti<IdTable>, V, std::move(allocators));
  testCase(ti<SplitColumnIdTable>, V, std::move(splitAllocators));
  testCase(ti<BufferedTable>, V, std::move(buffers));
  auto makeInt = [](auto el) { return static_cast<int>(el); };
  testCase(ti<IntTable>, makeInt);
}

// This helper function has to be used inside the `testCase` lambdas for the
// `runTestForDifferentTypes` function above whenever a copy of an `IdTable` has
// to be made. It is necessary because for some `IdTable` instantiations
// (for example when the data is stored in a `VectorWithExtraConstructor`) the
// `clone` member function needs additional arguments. Currently, the only
// additional argument is the filename for the copy for `IdTables` that store
// their data in a `VectorWithExtraConstructor`. For an example usage see the
// test cases below.
template <typename Table, typename... Args>
auto clone(const Table& table, Args... args) {
  if constexpr (requires { table.clone(); }) {
    return table.clone();
  } else {
    return table.clone(std::move(args)...);
  }
}

TEST(IdTable, push_back_and_assign) {
  // A lambda that is used as the `testCase` argument to the
  // `runTestForDifferentTypes` function (see above for details).
  auto runTestForIdTable = [](auto t, auto make, auto... additionalArgs) {
    using Table = typename decltype(t)::type;

    constexpr size_t NUM_ROWS = 30;
    constexpr size_t NUM_COLS = 4;

    Table t1{NUM_COLS, std::move(additionalArgs.at(0))...};
    // Fill the rows with numbers counting up from 1
    for (size_t i = 0; i < NUM_ROWS; i++) {
      t1.push_back({make(i * NUM_COLS + 1), make(i * NUM_COLS + 2),
                    make(i * NUM_COLS + 3), make(i * NUM_COLS + 4)});
    }

    IdTable t2{NUM_COLS, makeAllocator()};
    // Test the push_back function for spans
    for (size_t i = 0; i < NUM_ROWS; i++) {
      std::vector<ValueId> row;
      row.push_back(Id::makeFromInt(i * NUM_COLS + 1));
      row.push_back(Id::makeFromInt(i * NUM_COLS + 2));
      row.push_back(Id::makeFromInt(i * NUM_COLS + 3));
      row.push_back(Id::makeFromInt(i * NUM_COLS + 4));
      t2.push_back(row);
    }

    ASSERT_EQ(NUM_ROWS, t1.size());
    ASSERT_EQ(NUM_ROWS, t1.numRows());
    ASSERT_EQ(NUM_COLS, t1.numColumns());
    ASSERT_EQ(NUM_ROWS, t2.size());
    ASSERT_EQ(NUM_ROWS, t2.numRows());
    ASSERT_EQ(NUM_COLS, t2.numColumns());
    // Check the entries
    for (size_t i = 0; i < NUM_ROWS * NUM_COLS; i++) {
      ASSERT_EQ(make(i + 1), t1(i / NUM_COLS, i % NUM_COLS));
      ASSERT_EQ(Id::makeFromInt(i + 1), t2(i / NUM_COLS, i % NUM_COLS));
    }

    // Assign new values to the entries
    for (size_t i = 0; i < NUM_ROWS * NUM_COLS; i++) {
      t1(i / NUM_COLS, i % NUM_COLS) = make((NUM_ROWS * NUM_COLS) - i);
    }

    // Test for the new entries
    for (size_t i = 0; i < NUM_ROWS * NUM_COLS; i++) {
      ASSERT_EQ(t1(i / NUM_COLS, i % NUM_COLS),
                make((NUM_ROWS * NUM_COLS) - i));
    }
  };
  runTestForDifferentTypes<1>(runTestForIdTable, "idTableTest.pushBackAssign");
}

// __________________________________________________________________
TEST(IdTable, at) {
  // A lambda that is used as the `testCase` argument to the
  // `runTestForDifferentTypes` function (see above for details).
  auto runTestForIdTable = [](auto t, auto make, auto... additionalArgs) {
    using Table = typename decltype(t)::type;

    constexpr size_t NUM_ROWS = 30;
    constexpr size_t NUM_COLS = 4;

    Table t1{NUM_COLS, std::move(additionalArgs.at(0))...};
    // GCC 12 emits a spurious `-Wstringop-overflow` for the `__builtin_memmove`
    // in libstdc++'s bitwise-relocate path of `std::vector` growth when the
    // column storage is instantiated with `ValueId`: it derives a bogus
    // `[2^63, 2^64)` size range for the (unreachable) copy and treats it as an
    // overflow. This only surfaces here in the test, so we suppress it locally
    // instead of in `IdTable::resize` itself.
    DISABLE_STRINGOP_OVERFLOW_WARNINGS
    t1.resize(1);
    GCC_REENABLE_WARNINGS
    t1.at(0, 0) = make(42);
    ASSERT_EQ(t1.at(0, 0), make(42));
    ASSERT_EQ(std::as_const(t1).at(0, 0), make(42));
    // Valid row but invalid column
    ASSERT_ANY_THROW(t1.at(0, NUM_COLS));
    ASSERT_ANY_THROW(std::as_const(t1).at(0, NUM_COLS));

    // Valid column but invalid row
    ASSERT_ANY_THROW(t1.at(NUM_ROWS, 0));
    ASSERT_ANY_THROW(std::as_const(t1).at(NUM_ROWS, 0));
  };
  runTestForDifferentTypes<1>(runTestForIdTable, "idTableTest.at");
}

TEST(IdTable, insertAtEnd) {
  // A lambda that is used as the `testCase` argument to the
  // `runTestForDifferentTypes` function (see above for details).
  auto runTestForIdTable = [](auto t, auto make, auto... additionalArgs) {
    using Table = typename decltype(t)::type;

    Table t1{4, std::move(additionalArgs.at(0))...};
    t1.push_back({make(7), make(2), make(4), make(1)});
    t1.push_back({make(0), make(22), make(1), make(4)});

    Table init{4, std::move(additionalArgs.at(1))...};
    init.push_back({make(1), make(0), make(6), make(3)});
    init.push_back({make(3), make(1), make(8), make(2)});
    init.push_back({make(0), make(6), make(8), make(5)});
    init.push_back({make(9), make(2), make(6), make(8)});

    Table t2 = clone(init, std::move(additionalArgs.at(2))...);
    // Test inserting at the end
    t2.insertAtEnd(t1);
    for (size_t i = 0; i < init.size(); i++) {
      ASSERT_EQ(init[i], t2[i]) << i;
    }
    for (size_t i = 0; i < t1.size(); i++) {
      ASSERT_EQ(t1[i], t2[i + init.size()]);
    }
  };
  runTestForDifferentTypes<3>(runTestForIdTable, "idTableTest.insertAtEnd");
}

TEST(IdTable, insertSubsetAtEnd) {
  auto runTestForIdTable = [](auto t, auto make, auto... additionalArgs) {
    using Table = typename decltype(t)::type;

    Table src{3, std::move(additionalArgs.at(0))...};
    src.push_back({make(10), make(11), make(12)});
    src.push_back({make(20), make(21), make(22)});
    src.push_back({make(30), make(31), make(32)});

    Table dst{3, std::move(additionalArgs.at(1))...};
    dst.push_back({make(1), make(2), make(3)});

    // insert indices 2 and 0 (order-preserving)
    std::vector<size_t> indices{2, 0};
    dst.insertSubsetAtEnd(src, indices);

    // expected rows: original dst row, then src row 2, then src row 0
    ASSERT_EQ(dst.size(), 3u);
    EXPECT_EQ(dst[0][0], make(1));
    EXPECT_EQ(dst[0][1], make(2));
    EXPECT_EQ(dst[1][0], make(30));
    EXPECT_EQ(dst[2][0], make(10));
    EXPECT_EQ(dst[1][1], make(31));
    EXPECT_EQ(dst[2][1], make(11));
  };
  runTestForDifferentTypes<2>(runTestForIdTable,
                              "idTableTest.insertSubsetAtEnd");
}

// _____________________________________________________________________________
TEST(IdTable, insertAtEndWithPermutationAndLimit) {
  // A lambda that is used as the `testCase` argument to the
  // `runTestForDifferentTypes` function (see above for details).
  auto runTestForIdTable = [](auto t, auto make, auto... additionalArgs) {
    using Table = typename decltype(t)::type;

    Table init{4, std::move(additionalArgs.at(0))...};
    init.push_back({make(7), make(2), make(4), make(1)});
    init.push_back({make(0), make(22), make(1), make(4)});

    Table t1{3, std::move(additionalArgs.at(1))...};
    t1.push_back({make(1), make(0), make(6)});
    t1.push_back({make(3), make(1), make(8)});
    t1.push_back({make(0), make(6), make(8)});
    t1.push_back({make(9), make(2), make(6)});

    Table t2 = clone(init, std::move(additionalArgs.at(2))...);
    std::vector<ColumnIndex> permutation{2, 1, 0, 3};
    // Test inserting at the end
    t2.insertAtEnd(t1, 1, 3, permutation, make(1337));
    for (size_t i = 0; i < init.size(); i++) {
      ASSERT_EQ(init[i], t2[i]) << i;
    }
    ASSERT_EQ(t2.size(), init.size() + 2);

    EXPECT_EQ(t2.at(2, 0), make(8));
    EXPECT_EQ(t2.at(2, 1), make(1));
    EXPECT_EQ(t2.at(2, 2), make(3));
    EXPECT_EQ(t2.at(2, 3), make(1337));

    EXPECT_EQ(t2.at(3, 0), make(8));
    EXPECT_EQ(t2.at(3, 1), make(6));
    EXPECT_EQ(t2.at(3, 2), make(0));
    EXPECT_EQ(t2.at(3, 3), make(1337));
  };
  runTestForDifferentTypes<3>(runTestForIdTable,
                              "IdTable.insertAtEndWithPermutationAndLimit");
}

TEST(IdTable, reserve_and_resize) {
  // A lambda that is used as the `testCase` argument to the
  // `runTestForDifferentTypes` function (see above for details).
  auto runTestForIdTable = [](auto t, auto make, auto... additionalArgs) {
    using Table = typename decltype(t)::type;

    constexpr size_t NUM_ROWS = 34;
    constexpr size_t NUM_COLS = 20;

    // Test a reserve call before insertions
    Table t1(NUM_COLS, std::move(additionalArgs.at(0))...);
    t1.reserve(NUM_ROWS);

    // Fill the rows with numbers counting up from 1
    for (size_t i = 0; i < NUM_ROWS; i++) {
      t1.emplace_back();
      for (size_t j = 0; j < NUM_COLS; j++) {
        t1(i, j) = make(i * NUM_COLS + 1 + j);
      }
    }

    ASSERT_EQ(NUM_ROWS, t1.size());
    ASSERT_EQ(NUM_ROWS, t1.numRows());
    ASSERT_EQ(NUM_COLS, t1.numColumns());
    // check the entries
    for (size_t i = 0; i < NUM_ROWS * NUM_COLS; i++) {
      ASSERT_EQ(make(i + 1), t1(i / NUM_COLS, i % NUM_COLS));
    }

    // Test a resize call instead of insertions
    Table t2(NUM_COLS, std::move(additionalArgs.at(1))...);
    t2.resize(NUM_ROWS);

    // Fill the rows with numbers counting up from 1
    for (size_t i = 0; i < NUM_ROWS * NUM_COLS; i++) {
      t2(i / NUM_COLS, i % NUM_COLS) = make(i + 1);
    }

    ASSERT_EQ(NUM_ROWS, t2.size());
    ASSERT_EQ(NUM_ROWS, t2.numRows());
    ASSERT_EQ(NUM_COLS, t2.numColumns());
    // check the entries
    for (size_t i = 0; i < NUM_ROWS * NUM_COLS; i++) {
      ASSERT_EQ(make(i + 1), t2(i / NUM_COLS, i % NUM_COLS));
    }
  };
  runTestForDifferentTypes<2>(runTestForIdTable,
                              "idTableTest.reserveAndResize");
}

TEST(IdTable, copyAndMove) {
  // A lambda that is used as the `testCase` argument to the
  // `runTestForDifferentTypes` function (see above for details).
  auto runTestForIdTable = [](auto t, auto make, auto... additionalArgs) {
    using Table = typename decltype(t)::type;

    constexpr size_t NUM_ROWS = 100;
    constexpr size_t NUM_COLS = 4;

    Table t1(NUM_COLS, std::move(additionalArgs.at(0))...);
    // Fill the rows with numbers counting up from 1
    for (size_t i = 0; i < NUM_ROWS; i++) {
      t1.push_back({make(i * NUM_COLS + 1), make(i * NUM_COLS + 2),
                    make(i * NUM_COLS + 3), make(i * NUM_COLS + 4)});
    }

    // Test all copy and move constructors and assignment operators
    Table t2 = clone(t1, std::move(additionalArgs.at(1))...);
    Table t3{NUM_COLS, std::move(additionalArgs.at(2))...};
    t3 = clone(t1, std::move(additionalArgs.at(3))...);
    Table tmp = clone(t1, std::move(additionalArgs.at(4))...);
    Table t4(std::move(t1));
    Table t5{NUM_COLS, std::move(additionalArgs.at(5))...};
    t5 = std::move(tmp);

    // t1 and tmp have been moved from
    ASSERT_EQ(0, t1.numRows());
    ASSERT_EQ(0, tmp.numRows());

    ASSERT_EQ(NUM_ROWS, t2.size());
    ASSERT_EQ(NUM_ROWS, t2.numRows());
    ASSERT_EQ(NUM_COLS, t2.numColumns());

    ASSERT_EQ(NUM_ROWS, t3.size());
    ASSERT_EQ(NUM_ROWS, t3.numRows());
    ASSERT_EQ(NUM_COLS, t3.numColumns());

    ASSERT_EQ(NUM_ROWS, t4.size());
    ASSERT_EQ(NUM_ROWS, t4.numRows());
    ASSERT_EQ(NUM_COLS, t4.numColumns());

    ASSERT_EQ(NUM_ROWS, t5.size());
    ASSERT_EQ(NUM_ROWS, t5.numRows());
    ASSERT_EQ(NUM_COLS, t5.numColumns());

    // check the entries
    for (size_t i = 0; i < NUM_ROWS * NUM_COLS; i++) {
      ASSERT_EQ(make(i + 1), t2(i / NUM_COLS, i % NUM_COLS));
      ASSERT_EQ(make(i + 1), t3(i / NUM_COLS, i % NUM_COLS));
      ASSERT_EQ(make(i + 1), t4(i / NUM_COLS, i % NUM_COLS));
      ASSERT_EQ(make(i + 1), t5(i / NUM_COLS, i % NUM_COLS));
    }
  };

  runTestForDifferentTypes<6>(runTestForIdTable, "idTableTest.copyAndMove");
}

TEST(IdTable, erase) {
  constexpr size_t NUM_ROWS = 12;
  constexpr size_t NUM_COLS = 4;

  IdTable t1(NUM_COLS, makeAllocator());
  // Fill the rows with numbers counting up from 1
  for (size_t j = 0; j < 2 * NUM_ROWS; j++) {
    size_t i = j / 2;
    t1.push_back({V(i * NUM_COLS + 1), V(i * NUM_COLS + 2), V(i * NUM_COLS + 3),
                  V(i * NUM_COLS + 4)});
  }
  // i will underflow and then be larger than 2 * NUM_ROWS
  for (size_t i = 2 * NUM_ROWS - 1; i <= 2 * NUM_ROWS; i -= 2) {
    t1.erase(t1.begin() + i);
  }

  ASSERT_EQ(NUM_ROWS, t1.size());
  ASSERT_EQ(NUM_ROWS, t1.numRows());
  ASSERT_EQ(NUM_COLS, t1.numColumns());
  // check the entries
  for (size_t i = 0; i < NUM_ROWS * NUM_COLS; i++) {
    ASSERT_EQ(V(i + 1), t1(i / NUM_COLS, i % NUM_COLS));
  }

  t1.erase(t1.begin(), t1.end());
  ASSERT_EQ(0u, t1.size());
}

// Test that the rows before `beginIdx` stay, of the others only the kept ones,
// in order.
TEST(IdTable, keepOnlyRows) {
  auto table = makeIdTableFromVector(
      {{1, 10}, {2, 20}, {3, 30}, {4, 40}, {5, 50}, {6, 60}});
  table.keepOnlyRows(1, std::vector<char>{1, 0, 0, 1, 1});
  EXPECT_EQ(table, makeIdTableFromVector({{1, 10}, {2, 20}, {5, 50}, {6, 60}}));
}

// Test that several runs of kept rows after the first removed row are moved
// forward one after the other.
TEST(IdTable, keepOnlyRowsSeveralRuns) {
  auto table = makeIdTableFromVector({{1}, {2}, {3}, {4}, {5}, {6}, {7}});
  table.keepOnlyRows(0, std::vector<char>{1, 0, 1, 1, 0, 0, 1});
  EXPECT_EQ(table, makeIdTableFromVector({{1}, {3}, {4}, {7}}));
}

// Test that the table stays as it is if all rows are kept.
TEST(IdTable, keepOnlyRowsAllKept) {
  auto table = makeIdTableFromVector({{1}, {2}, {3}});
  table.keepOnlyRows(0, std::vector<char>{1, 1, 1});
  EXPECT_EQ(table, makeIdTableFromVector({{1}, {2}, {3}}));
}

// Test that only the rows before `beginIdx` stay.
TEST(IdTable, keepOnlyRowsNoneKept) {
  auto table = makeIdTableFromVector({{1}, {2}, {3}});
  table.keepOnlyRows(1, std::vector<char>{0, 0});
  EXPECT_EQ(table, makeIdTableFromVector({{1}}));
}

// Test that `isKept` has to cover all rows from `beginIdx` on.
TEST(IdTable, keepOnlyRowsWrongSizeThrows) {
  auto table = makeIdTableFromVector({{1}, {2}, {3}});
  EXPECT_THROW(table.keepOnlyRows(0, std::vector<char>{1, 1}),
               ad_utility::Exception);
}

// Test that each inserted row comes right before the row at its index: at the
// beginning, in the middle (two rows with the same index, in their order), and
// at the end.
TEST(IdTable, insertRows) {
  auto table = makeIdTableFromVector({{1, 10}, {2, 20}, {3, 30}});
  table.insertRows(makeIdTableFromVector({{5, 50}, {6, 60}, {7, 70}, {8, 80}}),
                   std::vector<size_t>{0, 2, 2, 3});
  EXPECT_EQ(
      table,
      makeIdTableFromVector(
          {{5, 50}, {1, 10}, {2, 20}, {6, 60}, {7, 70}, {3, 30}, {8, 80}}));
}

// Test that rows can be inserted into an empty table.
TEST(IdTable, insertRowsIntoEmptyTable) {
  IdTable table{1, makeAllocator()};
  table.insertRows(makeIdTableFromVector({{5}, {6}}),
                   std::vector<size_t>{0, 0});
  EXPECT_EQ(table, makeIdTableFromVector({{5}, {6}}));
}

// Test that inserting no rows leaves the table as it is.
TEST(IdTable, insertNoRows) {
  auto table = makeIdTableFromVector({{1}, {2}});
  table.insertRows(IdTable{1, makeAllocator()}, std::vector<size_t>{});
  EXPECT_EQ(table, makeIdTableFromVector({{1}, {2}}));
}

// Test that the indices have to be one per row, sorted and at most `size()`,
// and that the rows need the same number of columns as the table.
TEST(IdTable, insertRowsThrows) {
  auto table = makeIdTableFromVector({{1}, {2}});
  auto rows = makeIdTableFromVector({{5}, {6}});
  EXPECT_THROW(table.insertRows(rows, std::vector<size_t>{0}),
               ad_utility::Exception);
  EXPECT_THROW(table.insertRows(rows, std::vector<size_t>{1, 0}),
               ad_utility::Exception);
  EXPECT_THROW(table.insertRows(rows, std::vector<size_t>{0, 3}),
               ad_utility::Exception);
  EXPECT_THROW(table.insertRows(makeIdTableFromVector({{5, 50}}),
                                std::vector<size_t>{0}),
               ad_utility::Exception);
  EXPECT_EQ(table, makeIdTableFromVector({{1}, {2}}));
}

TEST(IdTable, iterating) {
  constexpr size_t NUM_ROWS = 42;
  constexpr size_t NUM_COLS = 17;

  IdTable t1(NUM_COLS, makeAllocator());
  // Fill the rows with numbers counting up from 1
  for (size_t i = 0; i < NUM_ROWS; i++) {
    t1.emplace_back();
    for (size_t j = 0; j < NUM_COLS; j++) {
      t1(i, j) = V(i * NUM_COLS + 1 + j);
    }
  }

  // Test the iterator equality operator
  ASSERT_EQ((t1.end() - 1) + 1, t1.end());
  IdTable::iterator it = t1.begin();
  for (size_t i = 0; i < NUM_ROWS; i++) {
    ++it;
  }
  ASSERT_EQ(t1.end(), it);

  size_t row_index = 0;
  for (auto row : t1) {
    for (size_t i = 0; i < NUM_COLS; i++) {
      ASSERT_EQ(V(row_index * NUM_COLS + i + 1), row[i]);
    }
    row_index++;
  }
}

TEST(IdTable, sortTest) {
  IdTable test(2, makeAllocator());
  test.push_back({V(3), V(1)});
  test.push_back({V(8), V(9)});
  test.push_back({V(1), V(5)});
  test.push_back({V(0), V(4)});
  test.push_back({V(5), V(8)});
  test.push_back({V(6), V(2)});

  IdTable orig = test.clone();

  // First check for the requirements of the iterator:
  // Value Swappable : swap rows 0 and 2
  IdTable::iterator i1 = test.begin();
  IdTable::iterator i2 = i1 + 2;
  std::iter_swap(i1, i2);
  ASSERT_EQ(orig[0], test[2]);
  ASSERT_EQ(orig.at(0), test.at(2));
  ASSERT_EQ(orig[2], test[0]);
  ASSERT_EQ(orig.at(2), test.at(0));

  // The value is move Assignable : create a temporary copy of 3 and move it to
  // 1
  i1 = test.begin() + 1;
  i2 = i1 + 3;
  IdTable::row_type tmp(2);
  tmp = *i2;
  *i1 = std::move(tmp);
  ASSERT_EQ(orig[4], test[1]);
  ASSERT_EQ(orig[4], test[4]);

  // The value is move constructible: move construct from a row in the table
  i1 = test.begin() + 4;
  IdTable::row_type tmp2(*i1);
  ASSERT_EQ(*i1, tmp2);

  // Now try the actual sort
  test = orig.clone();
  ql::ranges::sort(test, std::less<>{}, [](const auto& row) { return row[0]; });

  // The sorted order of the orig tables should be:
  // 3, 2, 0, 4, 5, 1
  ASSERT_EQ(orig[3], test[0]);
  ASSERT_EQ(orig[2], test[1]);
  ASSERT_EQ(orig[0], test[2]);
  ASSERT_EQ(orig[4], test[3]);
  ASSERT_EQ(orig[5], test[4]);
  ASSERT_EQ(orig[1], test[5]);

  // The same tests for the const and mutable overloads of `at()`.
  ASSERT_EQ(orig.at(3), test.at(0));
  ASSERT_EQ(orig.at(2), test.at(1));
  ASSERT_EQ(orig.at(0), test.at(2));
  ASSERT_EQ(orig.at(4), test.at(3));
  ASSERT_EQ(orig.at(5), test.at(4));
  ASSERT_EQ(orig.at(1), test.at(5));

  ASSERT_EQ(std::as_const(orig).at(3), std::as_const(test).at(0));
  ASSERT_EQ(std::as_const(orig).at(2), std::as_const(test).at(1));
  ASSERT_EQ(std::as_const(orig).at(0), std::as_const(test).at(2));
  ASSERT_EQ(std::as_const(orig).at(4), std::as_const(test).at(3));
  ASSERT_EQ(std::as_const(orig).at(5), std::as_const(test).at(4));
  ASSERT_EQ(std::as_const(orig).at(1), std::as_const(test).at(5));
}

// =============================================================================
// IdTableStatic tests
// =============================================================================

TEST(IdTableStaticTest, push_back_and_assign) {
  constexpr size_t NUM_ROWS = 30;
  constexpr size_t NUM_COLS = 4;

  IdTableStatic<NUM_COLS> t1{makeAllocator()};
  // Fill the rows with numbers counting up from 1
  for (size_t i = 0; i < NUM_ROWS; i++) {
    t1.push_back({V(i * NUM_COLS + 1), V(i * NUM_COLS + 2), V(i * NUM_COLS + 3),
                  V(i * NUM_COLS + 4)});
  }

  ASSERT_EQ(NUM_ROWS, t1.size());
  ASSERT_EQ(NUM_ROWS, t1.numRows());
  ASSERT_EQ(NUM_COLS, t1.numColumns());
  // check the entries
  for (size_t i = 0; i < NUM_ROWS * NUM_COLS; i++) {
    ASSERT_EQ(V(i + 1), t1(i / NUM_COLS, i % NUM_COLS));
  }

  // assign new values to the entries
  for (size_t i = 0; i < NUM_ROWS * NUM_COLS; i++) {
    t1(i / NUM_COLS, i % NUM_COLS) = V((NUM_ROWS * NUM_COLS) - i);
  }

  // test for the new entries
  for (size_t i = 0; i < NUM_ROWS * NUM_COLS; i++) {
    ASSERT_EQ(V((NUM_ROWS * NUM_COLS) - i), t1(i / NUM_COLS, i % NUM_COLS));
  }
}

TEST(IdTableStaticTest, insert) {
  IdTableStatic<4> t1{makeAllocator()};
  t1.push_back({V(7), V(2), V(4), V(1)});
  t1.push_back({V(0), V(22), V(1), V(4)});

  IdTableStatic<4> init{makeAllocator()};
  init.push_back({V(1), V(0), V(6), V(3)});
  init.push_back({V(3), V(1), V(8), V(2)});
  init.push_back({V(0), V(6), V(8), V(5)});
  init.push_back({V(9), V(2), V(6), V(8)});

  IdTableStatic<4> t2 = init.clone();

  // Test inserting at the end
  t2.insertAtEnd(t1);
  for (size_t i = 0; i < init.size(); i++) {
    for (size_t j = 0; j < init.numColumns(); j++) {
      EXPECT_EQ(init(i, j), t2(i, j)) << i << ", " << j;
    }
    EXPECT_EQ(init[i], t2[i]) << i << "th row was a mismatch";
  }
  for (size_t i = 0; i < t1.size(); i++) {
    ASSERT_EQ(t1[i], t2[i + init.size()]);
  }
}

TEST(IdTableStaticTest, reserve_and_resize) {
  constexpr size_t NUM_ROWS = 34;
  constexpr size_t NUM_COLS = 20;

  // Test a reserve call before insertions
  IdTableStatic<NUM_COLS> t1{makeAllocator()};
  t1.reserve(NUM_ROWS);

  // Fill the rows with numbers counting up from 1
  for (size_t i = 0; i < NUM_ROWS; i++) {
    t1.emplace_back();
    for (size_t j = 0; j < NUM_COLS; j++) {
      t1(i, j) = V(i * NUM_COLS + 1 + j);
    }
  }

  ASSERT_EQ(NUM_ROWS, t1.size());
  ASSERT_EQ(NUM_ROWS, t1.numRows());
  ASSERT_EQ(NUM_COLS, t1.numColumns());
  // check the entries
  for (size_t i = 0; i < NUM_ROWS * NUM_COLS; i++) {
    ASSERT_EQ(V(i + 1), t1(i / NUM_COLS, i % NUM_COLS));
  }

  // Test a resize call instead of insertions
  IdTableStatic<NUM_COLS> t2{makeAllocator()};
  t2.resize(NUM_ROWS);

  // Fill the rows with numbers counting up from 1
  for (size_t i = 0; i < NUM_ROWS * NUM_COLS; i++) {
    t2(i / NUM_COLS, i % NUM_COLS) = V(i + 1);
  }

  ASSERT_EQ(NUM_ROWS, t2.size());
  ASSERT_EQ(NUM_ROWS, t2.numRows());
  ASSERT_EQ(NUM_COLS, t2.numColumns());
  // check the entries
  for (size_t i = 0; i < NUM_ROWS * NUM_COLS; i++) {
    ASSERT_EQ(V(i + 1), t2(i / NUM_COLS, i % NUM_COLS));
  }
}

TEST(IdTableStaticTest, copyAndMove) {
  constexpr size_t NUM_ROWS = 100;
  constexpr size_t NUM_COLS = 4;

  IdTableStatic<NUM_COLS> t1{makeAllocator()};
  // Fill the rows with numbers counting up from 1
  for (size_t i = 0; i < NUM_ROWS; i++) {
    t1.push_back({V(i * NUM_COLS + 1), V(i * NUM_COLS + 2), V(i * NUM_COLS + 3),
                  V(i * NUM_COLS + 4)});
  }

  // Test all copy and move constructors and assignment operators
  IdTableStatic<NUM_COLS> t2 = t1.clone();
  IdTableStatic<NUM_COLS> t3 = t1.clone();
  IdTableStatic<NUM_COLS> tmp = t1.clone();
  IdTableStatic<NUM_COLS> t4(std::move(t1));
  IdTableStatic<NUM_COLS> t5 = std::move(tmp);

  ASSERT_EQ(NUM_ROWS, t2.size());
  ASSERT_EQ(NUM_ROWS, t2.numRows());
  ASSERT_EQ(NUM_COLS, t2.numColumns());

  ASSERT_EQ(NUM_ROWS, t3.size());
  ASSERT_EQ(NUM_ROWS, t3.numRows());
  ASSERT_EQ(NUM_COLS, t3.numColumns());

  ASSERT_EQ(NUM_ROWS, t4.size());
  ASSERT_EQ(NUM_ROWS, t4.numRows());
  ASSERT_EQ(NUM_COLS, t4.numColumns());

  ASSERT_EQ(NUM_ROWS, t5.size());
  ASSERT_EQ(NUM_ROWS, t5.numRows());
  ASSERT_EQ(NUM_COLS, t5.numColumns());

  // check the entries
  for (size_t i = 0; i < NUM_ROWS * NUM_COLS; i++) {
    ASSERT_EQ(V(i + 1), t2(i / NUM_COLS, i % NUM_COLS));
    ASSERT_EQ(V(i + 1), t3(i / NUM_COLS, i % NUM_COLS));
    ASSERT_EQ(V(i + 1), t4(i / NUM_COLS, i % NUM_COLS));
    ASSERT_EQ(V(i + 1), t5(i / NUM_COLS, i % NUM_COLS));
  }
}

TEST(IdTableTest, statusAfterMove) {
  {
    IdTableStatic<3> t1{makeAllocator()};
    t1.push_back(std::array{V(1), V(42), V(2304)});

    auto t2 = std::move(t1);
    // `t1` is valid and still has the same number of columns, but they now are
    // empty.
    ASSERT_EQ(3, t1.numColumns());
    ASSERT_EQ(0, t1.numRows());
    ASSERT_NO_THROW(t1.push_back(std::array{V(4), V(16), V(23)}));
    ASSERT_EQ(1, t1.numRows());
    ASSERT_EQ((static_cast<std::array<Id, 3>>(t1[0])),
              (std::array{V(4), V(16), V(23)}));
  }
  {
    // The same behavior also holds for an `IdTable` with a custom column
    // storage type that needs constructor arguments.
    using Buffer = VectorWithExtraConstructor<Id>;
    Buffer buffer(0, "IdTableTest.statusAfterMove.dat");
    using BufferedTable = columnBasedIdTable::IdTable<Id, 1, Buffer>;
    BufferedTable table{1, std::array{std::move(buffer)}};
    table.push_back(std::array{V(19)});
    auto t2 = std::move(table);
    // The moved-from `table` is valid and still has the same number of columns,
    // but they are now empty.
    ASSERT_EQ(1, table.numColumns());
    ASSERT_EQ(0, table.numRows());
    ASSERT_NO_THROW(table.push_back(std::array{V(4)}));
    ASSERT_NO_THROW(table.resize(42));
    ASSERT_EQ(table.size(), 42u);
    ASSERT_EQ(table(0, 0), V(4));
  }
}

TEST(IdTableStaticTest, erase) {
  constexpr size_t NUM_ROWS = 12;
  constexpr size_t NUM_COLS = 4;

  IdTableStatic<NUM_COLS> t1{makeAllocator()};
  // Fill the rows with numbers counting up from 1
  for (size_t j = 0; j < 2 * NUM_ROWS; j++) {
    size_t i = j / 2;
    t1.push_back({V(i * NUM_COLS + 1), V(i * NUM_COLS + 2), V(i * NUM_COLS + 3),
                  V(i * NUM_COLS + 4)});
  }
  // i will underflow and then be larger than 2 * NUM_ROWS
  for (size_t i = 2 * NUM_ROWS - 1; i <= 2 * NUM_ROWS; i -= 2) {
    t1.erase(t1.begin() + i);
  }

  ASSERT_EQ(NUM_ROWS, t1.size());
  ASSERT_EQ(NUM_ROWS, t1.numRows());
  ASSERT_EQ(NUM_COLS, t1.numColumns());
  // check the entries
  for (size_t i = 0; i < NUM_ROWS * NUM_COLS; i++) {
    ASSERT_EQ(V(i + 1), t1(i / NUM_COLS, i % NUM_COLS));
  }

  t1.erase(t1.begin(), t1.end());
  ASSERT_EQ(0u, t1.size());
}

TEST(IdTableStaticTest, iterating) {
  constexpr size_t NUM_ROWS = 42;
  constexpr size_t NUM_COLS = 17;

  IdTableStatic<NUM_COLS> t1{makeAllocator()};
  // Fill the rows with numbers counting up from 1
  for (size_t i = 0; i < NUM_ROWS; i++) {
    t1.emplace_back();
    for (size_t j = 0; j < NUM_COLS; j++) {
      t1(i, j) = V(i * NUM_COLS + 1 + j);
    }
  }

  // Test the iterator equality operator
  ASSERT_EQ((t1.end() - 1) + 1, t1.end());
  IdTableStatic<NUM_COLS>::iterator it = t1.begin();
  for (size_t i = 0; i < NUM_ROWS; i++) {
    ++it;
  }
  ASSERT_EQ(t1.end(), it);

  size_t row_index = 0;
  for (const IdTableStatic<NUM_COLS>::row_type& row : t1) {
    for (size_t i = 0; i < NUM_COLS; i++) {
      ASSERT_EQ(V(row_index * NUM_COLS + i + 1), row[i]);
    }
    row_index++;
  }
}

// =============================================================================
// Conversion Tests
// =============================================================================
TEST(IdTable, conversion) {
  IdTable table(3, makeAllocator());
  table.push_back({V(4), V(1), V(0)});
  table.push_back({V(1), V(7), V(8)});
  table.push_back({V(7), V(12), V(2)});
  table.push_back({V(9), V(3), V(4)});

  IdTable initial = table.clone();

  IdTableStatic<3> s = std::move(table).toStatic<3>();
  ASSERT_EQ(4u, s.size());
  ASSERT_EQ(3u, s.numColumns());
  for (size_t i = 0; i < s.size(); i++) {
    for (size_t j = 0; j < s.numColumns(); j++) {
      ASSERT_EQ(initial(i, j), s(i, j));
    }
  }

  table = std::move(s).toDynamic();
  ASSERT_EQ(4u, table.size());
  ASSERT_EQ(3u, table.numColumns());
  for (size_t i = 0; i < table.size(); i++) {
    for (size_t j = 0; j < table.numColumns(); j++) {
      ASSERT_EQ(initial(i, j), table(i, j));
    }
  }

  auto view = table.asStaticView<3>();
  static_assert(std::is_same_v<decltype(view), IdTableView<3>>);
  ASSERT_EQ(4u, view.size());
  ASSERT_EQ(3u, view.numColumns());
  for (size_t i = 0; i < view.size(); i++) {
    for (size_t j = 0; j < view.numColumns(); j++) {
      ASSERT_EQ(initial(i, j), view(i, j));
    }
  }

  // Test with more than 5 columns
  IdTable tableVar(6, makeAllocator());
  tableVar.push_back({V(1), V(2), V(3), V(6), V(5), V(9)});
  tableVar.push_back({V(0), V(4), V(3), V(4), V(5), V(3)});
  tableVar.push_back({V(3), V(2), V(3), V(2), V(5), V(6)});
  tableVar.push_back({V(5), V(5), V(9), V(4), V(7), V(0)});

  IdTable initialVar = tableVar.clone();

  IdTableStatic<6> staticVar = std::move(tableVar).toStatic<6>();
  ASSERT_EQ(initialVar.size(), staticVar.size());
  ASSERT_EQ(initialVar.numColumns(), staticVar.numColumns());
  for (size_t i = 0; i < staticVar.size(); i++) {
    for (size_t j = 0; j < staticVar.numColumns(); j++) {
      ASSERT_EQ(initialVar(i, j), staticVar(i, j));
    }
  }

  IdTable dynamicVar = std::move(staticVar).toDynamic();
  ASSERT_EQ(initialVar.size(), dynamicVar.size());
  ASSERT_EQ(initialVar.numColumns(), dynamicVar.numColumns());
  for (size_t i = 0; i < dynamicVar.size(); i++) {
    for (size_t j = 0; j < dynamicVar.numColumns(); j++) {
      ASSERT_EQ(initialVar(i, j), dynamicVar(i, j));
    }
  }

  auto viewVar = std::move(dynamicVar).asStaticView<6>();
  static_assert(std::is_same_v<decltype(viewVar), IdTableView<6>>);
  ASSERT_EQ(initialVar.size(), viewVar.size());
  ASSERT_EQ(initialVar.numColumns(), viewVar.numColumns());
  for (size_t i = 0; i < viewVar.size(); i++) {
    for (size_t j = 0; j < viewVar.numColumns(); j++) {
      ASSERT_EQ(initialVar(i, j), viewVar(i, j));
    }
  }
}

TEST(IdTable, empty) {
  using IntTable = columnBasedIdTable::IdTable<int, 0>;
  IntTable t{3};
  ASSERT_TRUE(t.empty());
  t.emplace_back();
  ASSERT_FALSE(t.empty());
}

TEST(IdTable, frontAndBack) {
  using IntTable = columnBasedIdTable::IdTable<int, 0>;
  IntTable t{1};
  t.resize(3);
  t(0, 0) = 42;
  t(2, 0) = 43;
  ASSERT_EQ(42, t.front()[0]);
  ASSERT_EQ(42, std::as_const(t).front()[0]);
  ASSERT_EQ(43, t.back()[0]);
  ASSERT_EQ(43, std::as_const(t).back()[0]);
}

TEST(IdTable, setColumnSubset) {
  using IntTable = columnBasedIdTable::IdTable<int, 0>;
  IntTable t{3};  // three columns.
  t.push_back({0, 10, 20});
  t.push_back({1, 11, 21});
  t.push_back({2, 12, 22});
  {
    auto view =
        t.asColumnSubsetView(std::array{ColumnIndex(2), ColumnIndex(0)});
    ASSERT_EQ(2, view.numColumns());
    ASSERT_EQ(3, view.numRows());
    ASSERT_THAT(view.getColumn(0), ::testing::ElementsAre(20, 21, 22));
    ASSERT_THAT(view.getColumn(1), ::testing::ElementsAre(0, 1, 2));
    // Column index too large
    ASSERT_ANY_THROW(t.asColumnSubsetView(std::array{ColumnIndex{3}}));
  }
  t.setColumnSubset(std::array{ColumnIndex(2), ColumnIndex(0)});
  ASSERT_EQ(2, t.numColumns());
  ASSERT_EQ(3, t.numRows());
  ASSERT_THAT(t.getColumn(0), ::testing::ElementsAre(20, 21, 22));
  ASSERT_THAT(t.getColumn(1), ::testing::ElementsAre(0, 1, 2));

  // Empty column subset
  t.setColumnSubset(std::array<ColumnIndex, 0>{});
  ASSERT_EQ(0, t.numColumns());

  // Duplicate columns are not allowed.
  ASSERT_ANY_THROW(t.setColumnSubset(std::vector<ColumnIndex>{0, 0, 1}));
  // A column index is out of range.
  ASSERT_ANY_THROW(t.setColumnSubset(std::vector<ColumnIndex>{1, 2}));
}

TEST(IdTableStatic, setColumnSubset) {
  using IntTable = columnBasedIdTable::IdTable<int, 3>;
  IntTable t;
  t.push_back({0, 10, 20});
  t.push_back({1, 11, 21});
  t.push_back({2, 12, 22});
  t.setColumnSubset(std::array{ColumnIndex(2), ColumnIndex(0), ColumnIndex(1)});
  ASSERT_EQ(3, t.numColumns());
  ASSERT_EQ(3, t.numRows());
  ASSERT_THAT(t.getColumn(0), ::testing::ElementsAre(20, 21, 22));
  ASSERT_THAT(t.getColumn(1), ::testing::ElementsAre(0, 1, 2));
  ASSERT_THAT(t.getColumn(2), ::testing::ElementsAre(10, 11, 12));

  // Duplicate columns are not allowed.
  ASSERT_ANY_THROW(t.setColumnSubset(std::vector<ColumnIndex>{0, 0, 1}));
  // A column index is out of range.
  ASSERT_ANY_THROW(t.setColumnSubset(std::vector<ColumnIndex>{1, 2, 3}));

  // For static tables, we need a permutation, a real subset is not allowed.
  ASSERT_ANY_THROW(t.setColumnSubset(std::vector<ColumnIndex>{1, 2}));
}
TEST(IdTable, deleteColumn) {
  using IntTable = columnBasedIdTable::IdTable<int, 0>;
  IntTable t{3};  // three columns.
  t.push_back({0, 10, 20});
  t.push_back({1, 11, 21});
  t.push_back({2, 12, 22});

  EXPECT_ANY_THROW(t.deleteColumn(3));
  EXPECT_ANY_THROW(t.deleteColumn(4));
  ASSERT_NO_THROW(t.deleteColumn(1));
  // Set up the expected table.
  // The middle column was dropped.
  IntTable e{2};
  e.push_back({0, 20});
  e.push_back({1, 21});
  e.push_back({2, 22});
  EXPECT_EQ(t.numRows(), 3);
  EXPECT_EQ(t.numColumns(), 2);
  EXPECT_EQ(t, e);

  ASSERT_NO_THROW(t.deleteColumn(1));
  ASSERT_NO_THROW(t.deleteColumn(0));
  // No more columns left
  EXPECT_EQ(t.numColumns(), 0);
  EXPECT_EQ(t.numRows(), 3);
}

TEST(IdTable, cornerCases) {
  using Dynamic = columnBasedIdTable::IdTable<int, 0>;
  {
    Dynamic dynamic;
    dynamic.setNumColumns(12);
    ASSERT_NO_THROW(dynamic.asStaticView<12>());
    ASSERT_NO_THROW(dynamic.asStaticView<0>());
    ASSERT_ANY_THROW(dynamic.asStaticView<6>());
  }
  {
    Dynamic dynamic;
    // dynamic has 0 rows;
    ASSERT_ANY_THROW(dynamic.at(0));
    ASSERT_ANY_THROW(std::as_const(dynamic).at(0));
  }
  {
    Dynamic dynamic;
    dynamic.setNumColumns(12);
    dynamic.emplace_back();
    dynamic(0, 3) = -24;
    // `setNumColumns` may only be called on an empty table.
    ASSERT_ANY_THROW(dynamic.setNumColumns(3));
    // Wrong number of columns on a non-empty table.
    ASSERT_ANY_THROW(std::move(dynamic).toStatic<3>());
    auto dynamic2 = std::move(dynamic).toStatic<0>();
    ASSERT_EQ(dynamic2.numColumns(), 12u);
    ASSERT_EQ(dynamic2.numRows(), 1u);
    ASSERT_EQ(dynamic2(0, 3), -24);
  }

  using WidthTwo = columnBasedIdTable::IdTable<int, 2>;
  // Wrong number of columns in the constructor.
  ASSERT_ANY_THROW(WidthTwo(3));

  {
    // Test everything that can go wrong when passing in the storage explicitly.
    // This is `vector<vector<int>>` but with a `default_init_allocator`.
    Dynamic::Storage columns;
    columns.resize(2);
    // Wrong number of columns in the constructor
    ASSERT_ANY_THROW(WidthTwo(3, columns));
    // Too few columns.
    columns.resize(1);
    ASSERT_ANY_THROW(WidthTwo(2, columns));
    columns.resize(2);
    columns[0].push_back(42);
    // One of the columns isn't empty
    ASSERT_ANY_THROW(WidthTwo(2, columns));
  }
}

namespace {
// Match an allocator with the memory limit from which exactly `numIds`
// entries of an `Id` column are allocated.
MATCHER_P2(hasAllocatedIds, numIds, limit,
           (negation ? "has not " : "has ") + std::to_string(numIds) +
               " Ids allocated") {
  const auto memoryLeft = arg.amountMemoryLeft();
  *result_listener << "which has " << memoryLeft.getBytes() << " bytes left";
  return memoryLeft == limit - ad_utility::MemorySize::bytes(
                                   numIds * BYTES_PER_ID_COLUMN_ENTRY);
}
}  // namespace

TEST(IdTable, shrinkToFit) {
  // Note: The behavior of the following test case depends on the implementation
  // of `std::vector::reserve` and `std::vector::push_back`. It might be
  // necessary to change them if one of our used standard libraries has a
  // different behavior, but this is unlikely due to ABI stability goals between
  // library versions.
  using namespace ad_utility::memory_literals;
  const auto limit = 1_kB;
  auto allocator = qlever::makeAllocatorWithLimit<Id>(limit);
  IdTable table{2, allocator};
  ASSERT_THAT(allocator, hasAllocatedIds(0, limit));
  // Reserving 20 rows allocates 20 rows of 2 columns, and two `emplace_back`s
  // do not change that.
  table.reserve(20);
  ASSERT_TRUE(table.empty());
  ASSERT_THAT(allocator, hasAllocatedIds(20 * 2, limit));
  table.emplace_back();
  table.emplace_back();
  ASSERT_EQ(table.numRows(), 2u);
  ASSERT_THAT(allocator, hasAllocatedIds(20 * 2, limit));
  // `shrinkToFit` releases all but the 2 rows of 2 columns.
  table.shrinkToFit();
  ASSERT_EQ(table.numRows(), 2u);
  ASSERT_THAT(allocator, hasAllocatedIds(2 * 2, limit));
}

TEST(IdTable, staticAsserts) {
  static_assert(std::is_trivially_copyable_v<IdTableStatic<1>::iterator>);
  static_assert(std::is_trivially_copyable_v<IdTableStatic<1>::const_iterator>);
  static_assert(ql::ranges::random_access_range<IdTable>);
  static_assert(ql::ranges::random_access_range<IdTableStatic<1>>);

  static_assert(std::is_copy_constructible_v<IdTableView<1>>);
}

TEST(IdTable, constructorsAreSfinaeFriendly) {
  // Check, that constructors that take no allocator are disabled if the
  // allocator is not default-constructible.

  // `IdTable` (in the public namespace) is templated on an
  // `AllocatorWithMemoryLimit` which is not default-constructible.
  static_assert(!std::is_default_constructible_v<IdTable>);
  static_assert(!std::is_constructible_v<IdTable, size_t>);

  using IntTable = columnBasedIdTable::IdTable<int, 0>;
  //`IntTable` uses `std::allocator`, which is default-constructible.
  static_assert(std::is_default_constructible_v<IntTable>);
  static_assert(std::is_constructible_v<IntTable, size_t>);
}

// _____________________________________________________________________________
TEST(IdTable, addEmptyColumn) {
  using ::testing::ElementsAre;
  using ::testing::Eq;
  IdTable table{1, ad_utility::makeUnlimitedAllocator<Id>()};
  table.push_back({V(1)});
  table.push_back({V(2)});

  table.addEmptyColumn();

  EXPECT_EQ(table.numColumns(), 2);
  EXPECT_THAT(table.getColumn(0), ElementsAre(V(1), V(2)));
  // The new column is uninitialized, so we can't make any more specific
  // assertions about its content here.
  EXPECT_EQ(table.getColumn(1).size(), 2);
}

// Test that a range algorithm accepts a function that takes `IdRef`,
// `ConstIdRef`, `auto&&` or `Id` for a column of an `IdTable` in both layouts
// (see `std::indirectly_unary_invocable` and the comment above
// `CanRangesForEach` in `IdColumnTest.cpp`). Without `USE_SPLIT_LAYOUT`,
// `IdRef` and `ConstIdRef` are `Id&` and `const Id&`, with it they are proxies
// that can also refer to an `Id` (see `IdRef.h`).
TEST(IdTable, rangeAlgorithmOnColumnWithIdRef) {
  // A table with one column and three rows, and a const reference to it.
  IdTable table{1, ad_utility::makeUnlimitedAllocator<Id>()};
  table.push_back({V(1)});
  table.push_back({V(2)});
  table.push_back({V(3)});
  const auto& constTable = table;

  // Write via `IdRef`.
  ql::ranges::for_each(table.getColumn(0), [](IdRef id) { id = V(7); });
  EXPECT_THAT(table.getColumn(0), ::testing::ElementsAre(V(7), V(7), V(7)));

  // Read via `ConstIdRef`.
  size_t numSevens = 0;
  ql::ranges::for_each(constTable.getColumn(0), [&numSevens](ConstIdRef id) {
    numSevens += (id == V(7)) ? 1 : 0;
  });
  EXPECT_EQ(numSevens, 3);

  // Write via `auto&&`. This needs `AD_FWD`, because the proxy of the split
  // layout can only be assigned to as an rvalue.
  ql::ranges::for_each(table.getColumn(0),
                       [](auto&& id) -> void { AD_FWD(id) = V(8); });
  EXPECT_THAT(table.getColumn(0), ::testing::ElementsAre(V(8), V(8), V(8)));

  // Read via `auto&&`.
  size_t numEights = 0;
  ql::ranges::for_each(
      constTable.getColumn(0),
      [&numEights](auto&& id) -> void { numEights += (id == V(8)) ? 1 : 0; });
  EXPECT_EQ(numEights, 3);

  // Read via `Id` (by value).
  numEights = 0;
  ql::ranges::for_each(table.getColumn(0), [&numEights](const Id id) {
    numEights += (id == V(8)) ? 1 : 0;
  });
  EXPECT_EQ(numEights, 3);
}

// _____________________________________________________________________________
TEST(IdTable, moveOrClone) {
  IdTable table{1, ad_utility::makeUnlimitedAllocator<Id>()};
  table.push_back({V(1)});
  table.push_back({V(2)});

  auto t2 = table.moveOrClone();
  EXPECT_EQ(table, t2);
  auto t3 = std::move(table).moveOrClone();
  EXPECT_EQ(t3, t2);
  // `table` was moved from.
  EXPECT_TRUE(table.empty());
}

// ______________________________________________________________________________
TEST(IdTable, moveOrCloneOnView) {
  IdTable table{1, ad_utility::makeUnlimitedAllocator<Id>()};
  table.push_back({V(1)});
  table.push_back({V(2)});

  IdTableView<0> view = table.asStaticView<0>();
  // `moveOrClone()` on a view (lvalue) returns a deep-owned clone, not a view.
  IdTable cloned = view.moveOrClone();
  EXPECT_EQ(cloned, table);
  EXPECT_NE(memoryOf(cloned.getColumn(0)), memoryOf(table.getColumn(0)));

  // `moveOrClone()` on a view rvalue also returns a deep-owned clone, since
  // views cannot transfer ownership.
  IdTable cloned2 = std::move(view).moveOrClone();
  EXPECT_EQ(cloned2, table);
  EXPECT_NE(memoryOf(cloned2.getColumn(0)), memoryOf(table.getColumn(0)));
}

// ____________________________________________________________________________
TEST(IdTable, fromColumns) {
  IdColumn col0{V(1), V(2), V(3)};
  IdColumn col1{V(4), V(5), V(6)};
  auto allocator = makeAllocator();

  IdTableView<0>::ViewSpans columns{col0, col1};
  auto view = IdTableView<0>::fromColumns(columns, 2, 3, allocator);

  ASSERT_EQ(view.numColumns(), 2u);
  ASSERT_EQ(view.numRows(), 3u);
  for (size_t i = 0; i < 3; ++i) {
    EXPECT_EQ(view(i, 0), col0[i]);
    EXPECT_EQ(view(i, 1), col1[i]);
  }
  // The view must not copy the data: its columns are the very same memory as
  // `col0`/`col1`.
  EXPECT_EQ(memoryOf(view.getColumn(0)), memoryOf(col0));
  EXPECT_EQ(memoryOf(view.getColumn(1)), memoryOf(col1));

  // The `columns` and the passed in `numColumns` must be consistent.
  AD_EXPECT_THROW_WITH_MESSAGE(
      IdTableView<0>::fromColumns(columns, 3, 3, allocator),
      ::testing::HasSubstr("Assertion"));

  // Each of the `columns` must have exactly `numRows` elements.
  AD_EXPECT_THROW_WITH_MESSAGE(
      IdTableView<0>::fromColumns(columns, 2, 2, allocator),
      ::testing::HasSubstr("Assertion"));

  // A statically-sized `IdTableView<N>` requires `numColumns == N`.
  AD_EXPECT_THROW_WITH_MESSAGE(
      IdTableView<2>::fromColumns(columns, 3, 3, allocator),
      ::testing::HasSubstr("Assertion"));

  // Constructing a static `IdTableView<2>` with the correct `numColumns`
  // works and yields the same contents as the dynamic view above.
  auto staticView = IdTableView<2>::fromColumns(columns, 2, 3, allocator);
  ASSERT_EQ(staticView.numColumns(), 2u);
  ASSERT_EQ(staticView.numRows(), 3u);
  for (size_t i = 0; i < 3; ++i) {
    EXPECT_EQ(staticView(i, 0), col0[i]);
    EXPECT_EQ(staticView(i, 1), col1[i]);
  }
  EXPECT_EQ(memoryOf(staticView.getColumn(0)), memoryOf(col0));
  EXPECT_EQ(memoryOf(staticView.getColumn(1)), memoryOf(col1));
}

// Test that `capacityRows` is the number of rows for which memory is
// allocated, for both layouts of the table.
template <typename T>
class IdTableCapacityTest : public testing::Test {};
using CapacityTestTypes = testing::Types<IdTable, SplitColumnIdTable>;
TYPED_TEST_SUITE(IdTableCapacityTest, CapacityTestTypes);

TYPED_TEST(IdTableCapacityTest, capacityRows) {
  TypeParam table{2, ad_utility::makeUnlimitedAllocator<Id>()};
  EXPECT_EQ(table.capacityRows(), 0u);
  table.reserve(10);
  EXPECT_EQ(table.capacityRows(), 10u);
  table.push_back({V(1), V(2)});
  EXPECT_EQ(table.numRows(), 1u);
  EXPECT_EQ(table.capacityRows(), 10u);
  table.shrinkToFit();
  EXPECT_EQ(table.capacityRows(), 1u);
  // A table without columns has no memory.
  TypeParam noColumns{0, ad_utility::makeUnlimitedAllocator<Id>()};
  EXPECT_EQ(noColumns.capacityRows(), 0u);
}

// ____________________________________________________________________________
// Typed test fixture for `subView`, covering the owned `IdTable`, an
// `IdTableView<0>` and an `IdTable` with split columns.
template <typename T>
class IdTableSubViewTest : public testing::Test {};
using SubViewTestTypes =
    testing::Types<IdTable, IdTableView<0>, SplitColumnIdTable>;
TYPED_TEST_SUITE(IdTableSubViewTest, SubViewTestTypes);

TYPED_TEST(IdTableSubViewTest, subView) {
  auto alloc = ad_utility::makeUnlimitedAllocator<Id>();
  // The table that owns the data: a view refers to an `IdTable`.
  using Table = std::conditional_t<std::is_same_v<TypeParam, IdTableView<0>>,
                                   IdTable, TypeParam>;
  Table table{2, alloc};
  for (int i = 0; i < 5; ++i) {
    table.push_back({V(i * 10), V(i * 10 + 1)});
  }

  // Shared test body: run all `subView` assertions on `target`, which is
  // either the owned `table` itself or a view of it.
  auto runTests = [&](auto& target) {
    // Full range: `subView(0, numRows)` must equal the original table.
    auto fullView = target.subView(0, 5);
    EXPECT_EQ(fullView.numRows(), 5u);
    EXPECT_EQ(fullView.numColumns(), 2u);
    // A view compares directly with an `IdTable` of the default columns, a
    // view of split columns only via a copy.
    if constexpr (std::is_same_v<Table, IdTable>) {
      EXPECT_EQ(fullView, table);
    } else {
      EXPECT_EQ(fullView.clone(), table);
    }

    // Empty sub-view: `subView(0, 0)` must have zero rows.
    auto emptyView = target.subView(0, 0);
    EXPECT_EQ(emptyView.numRows(), 0u);
    EXPECT_EQ(emptyView.numColumns(), 2u);

    // Suffix: rows [2, 5).
    auto suffixView = target.subView(2, 3);
    EXPECT_EQ(suffixView.numRows(), 3u);
    EXPECT_EQ(suffixView(0, 0), V(20));
    EXPECT_EQ(suffixView(0, 1), V(21));
    EXPECT_EQ(suffixView(2, 0), V(40));

    // Interior slice: rows [1, 3).
    auto sliceView = target.subView(1, 2);
    EXPECT_EQ(sliceView.numRows(), 2u);
    EXPECT_EQ(sliceView(0, 0), V(10));
    EXPECT_EQ(sliceView(1, 0), V(20));

    // `subView` is non-owning: data pointers point into the original table.
    if constexpr (std::is_reference_v<typename Table::reference>) {
      EXPECT_EQ(&sliceView(0, 0), &table(1, 0));
      EXPECT_EQ(&sliceView(1, 0), &table(2, 0));
    } else {
      // The entries of split columns (also of `IdTable` with
      // `USE_SPLIT_LAYOUT`) are proxies without an address, so the pointers of
      // their two arrays are compared.
      EXPECT_EQ(sliceView.getColumn(0).rawPayloads().data(),
                table.getColumn(0).rawPayloads().data() + 1);
      EXPECT_EQ(sliceView.getColumn(0).rawDatatypes().data(),
                table.getColumn(0).rawDatatypes().data() + 1);
    }

    // Out-of-range access must trigger a contract check.
    EXPECT_ANY_THROW(target.subView(3, 3));  // offset + size > numRows.
    EXPECT_ANY_THROW(target.subView(6, 0));  // offset > numRows.
  };

  if constexpr (std::is_same_v<TypeParam, IdTableView<0>>) {
    auto view = table.template asStaticView<0>();
    runTests(view);
  } else {
    runTests(table);
  }
}

namespace {
// A proxy object for an `Id`, like the element access of a column storage that
// does not store plain `Id`s would return it.
struct Proxy {
  Id id_;
  // Count the conversions to `Id`, so that a test can check that an operation
  // really went through the proxy.
  static inline size_t numConversions = 0;
  operator Id() const {
    ++numConversions;
    return id_;
  }
};

// The minimal interface of a table that the `RowReference` class needs, with an
// element access that returns a `Proxy` by value (and not an `Id&`).
struct TableReturningProxies {
  // Both are required by `RowReference`
  // (`Table::single_value_type` and `Table::numStaticColumns`).
  using single_value_type = Id;
  static constexpr int numStaticColumns = 2;
  std::array<Id, 2> row_{V(3), V(4)};

  size_t numColumns() const { return 2; }
  Proxy operator()(size_t, size_t column) const { return Proxy{row_[column]}; }
};
}  // namespace

// Test that `operator[]` of the `RowReference` (which uses
// `operatorBracketImpl`) returns exactly what the element access of the table
// returns: the `reference` of the `IdTable`, and the proxy for a table that
// returns proxies by value.
TEST(IdTable, rowReferenceOperatorBracket) {
  // The `IdTable` returns its `reference`.
  IdTable idTable{2, makeAllocator()};
  idTable.push_back({V(1), V(2)});
  IdTable::row_reference row = idTable[0];
  static_assert(std::is_same_v<decltype(row[0]), IdTable::reference>);
  row[1] = V(20);
  EXPECT_EQ(idTable(0, 1), V(20));

  // A table that returns proxies.
  using ConstRow = columnBasedIdTable::RowReference<TableReturningProxies,
                                                    ad_utility::IsConst::True>;
  using MutableRow =
      columnBasedIdTable::RowReference<TableReturningProxies,
                                       ad_utility::IsConst::False>;
  TableReturningProxies table;
  const ConstRow constRow{&table, 0};
  static_assert(std::is_same_v<decltype(constRow[0]), Proxy>);
  EXPECT_EQ(constRow[0].id_, V(3));
  EXPECT_EQ(constRow[1].id_, V(4));

  // The same for a non-const row reference.
  MutableRow mutableRow{&table, 0};
  static_assert(std::is_same_v<decltype(mutableRow[0]), Proxy>);
  EXPECT_EQ(mutableRow[1].id_, V(4));

  // Iterating over a row uses the same element access.
  std::vector<Id> ids;
  for (const auto& proxy : constRow) {
    ids.push_back(proxy.id_);
  }
  EXPECT_THAT(ids, ::testing::ElementsAre(V(3), V(4)));
}

// Test that a `RowReference` whose element access returns proxies can be
// materialized as a `Row` or `std::array` and compared to a `Row`. The
// elements are `Proxy`s inside `RowReference`, and only the conversion
// `Proxy` -> `Id` makes them `Id`s again, which is what `numConversions`
// counts.
TEST(IdTable, rowReferenceConversionAndComparisonWithProxies) {
  using ConstRow = columnBasedIdTable::RowReference<TableReturningProxies,
                                                    ad_utility::IsConst::True>;
  TableReturningProxies table;
  const ConstRow constRow{&table, 0};

  // Test that the elements that the conversions and the comparison read (via
  // `operator[]` of a temporary row reference and via the iterators) are
  // proxies.
  static_assert(std::is_same_v<decltype(std::move(constRow)[0]), Proxy>);
  static_assert(std::is_same_v<decltype(*constRow.begin()), Proxy>);

  // Test the conversion to a `Row`: each of the two proxies is converted.
  Proxy::numConversions = 0;
  columnBasedIdTable::Row<Id, 2> row = constRow;
  EXPECT_EQ(Proxy::numConversions, 2u);
  EXPECT_EQ(row[0], V(3));
  EXPECT_EQ(row[1], V(4));

  // Test the conversion to a `std::array`.
  Proxy::numConversions = 0;
  const auto array = static_cast<std::array<Id, 2>>(constRow);
  EXPECT_EQ(Proxy::numConversions, 2u);
  EXPECT_THAT(array, ::testing::ElementsAre(V(3), V(4)));

  // Test the comparison with a `Row`: the proxies are converted to compare
  // them to the `Id`s of the `Row`.
  Proxy::numConversions = 0;
  EXPECT_TRUE(constRow == row);
  EXPECT_GT(Proxy::numConversions, 0u);
  row[1] = V(5);
  EXPECT_TRUE(constRow != row);
}

namespace {
// Like in the split layout, the mutable and the const element access return
// different proxy types, and there is no conversion from the mutable to the
// const one.
struct MutableProxy {
  Id* id_;
};
struct ConstProxy {
  const Id* id_;
};
struct TableWithMutableAndConstProxies {
  using single_value_type = Id;
  static constexpr int numStaticColumns = 2;
  std::array<Id, 2> row_{V(3), V(4)};

  size_t numColumns() const { return 2; }
  MutableProxy operator()(size_t, size_t column) {
    return MutableProxy{&row_[column]};
  }
  ConstProxy operator()(size_t, size_t column) const {
    return ConstProxy{&row_[column]};
  }
};
}  // namespace

// Test that `reference` and `const_reference` of the `RowReference` are the
// types that the non-const and the const element access of the table return,
// and that `operator[]` only gives const access, also if the table has a
// mutable element access.
TEST(IdTable, rowReferenceReferenceTypedefs) {
  // The element types of the `IdTable` (`Id&` without the split layout).
  using Ref = IdTable::reference;
  using ConstRef = IdTable::const_reference;
  using Row = IdTable::row_reference;
  static_assert(std::is_same_v<Row::reference, Ref>);
  static_assert(std::is_same_v<Row::const_reference, ConstRef>);

  // A const row reference only has const access, so both typedefs are const.
  using ConstRow = IdTable::const_row_reference;
  static_assert(std::is_same_v<ConstRow::reference, ConstRef>);
  static_assert(std::is_same_v<ConstRow::const_reference, ConstRef>);

  IdTable idTable{2, makeAllocator()};
  idTable.push_back({V(1), V(2)});
  Row row = idTable[0];
  const Row& constRow = row;
  static_assert(std::is_same_v<decltype(row[0]), Ref>);
  static_assert(std::is_same_v<decltype(constRow[0]), ConstRef>);
  EXPECT_EQ(constRow[1], V(2));

  // A view has no mutable element access, so both typedefs are const.
  using ViewRow = IdTableView<0>::const_row_reference;
  static_assert(std::is_same_v<ViewRow::reference, ConstRef>);
  static_assert(std::is_same_v<ViewRow::const_reference, ConstRef>);

  // A table that only has a const element access, which returns proxies by
  // value (see above), has the proxy for both typedefs.
  using ProxyRow = columnBasedIdTable::RowReference<TableReturningProxies,
                                                    ad_utility::IsConst::False>;
  static_assert(std::is_same_v<ProxyRow::reference, Proxy>);
  static_assert(std::is_same_v<ProxyRow::const_reference, Proxy>);

  // The base class of the `RowReference` only allows mutable access for
  // rvalues, all other values (also a const rvalue) get const access.
  using Restricted = Row::Base;
  static_assert(std::is_same_v<decltype(std::declval<Restricted&&>()[0]), Ref>);
  static_assert(
      std::is_same_v<decltype(std::declval<Restricted&>()[0]), ConstRef>);
  static_assert(
      std::is_same_v<decltype(std::declval<const Restricted&>()[0]), ConstRef>);
  static_assert(std::is_same_v<decltype(std::declval<const Restricted&&>()[0]),
                               ConstRef>);
  Restricted restricted{&idTable, 0};
  std::move(restricted)[1] = V(7);
  EXPECT_EQ(restricted[1], V(7));
}

// Test that a const `RowReference` uses the const element access of the table,
// also if the mutable one returns a type that cannot be converted to the result
// of the const one.
TEST(IdTable, rowReferenceWithMutableAndConstProxies) {
  using Row = columnBasedIdTable::RowReference<TableWithMutableAndConstProxies,
                                               ad_utility::IsConst::False>;
  static_assert(std::is_same_v<Row::reference, MutableProxy>);
  static_assert(std::is_same_v<Row::const_reference, ConstProxy>);

  TableWithMutableAndConstProxies table;
  Row row{&table, 0};
  const Row& constRow = row;
  static_assert(std::is_same_v<decltype(row[0]), MutableProxy>);
  static_assert(std::is_same_v<decltype(constRow[0]), ConstProxy>);

  *row[0].id_ = V(5);
  EXPECT_EQ(*constRow[0].id_, V(5));
  EXPECT_EQ(*constRow[1].id_, V(4));
}

// Test that `clone` and `moveOrClone` copy the table in chunks of the given
// size, call the `chunkOperation` once per chunk and column, and propagate its
// exceptions.
TEST(IdTable, cloneWithChunkOperation) {
  IdTable table{2, makeAllocator()};
  for (size_t i = 0; i < 10; ++i) {
    table.push_back({V(i), V(100 + i)});
  }
  size_t numCalls = 0;
  auto countCalls = [&numCalls]() { ++numCalls; };

  // 10 rows in chunks of 3 rows are 4 chunks per column.
  IdTable clone = table.clone(countCalls, 3);
  EXPECT_EQ(clone, table);
  EXPECT_EQ(numCalls, 8);

  // The same for a view, which results in an owning table.
  numCalls = 0;
  IdTable cloneOfView = table.asStaticView<0>().clone(countCalls, 100);
  EXPECT_EQ(cloneOfView, table);
  EXPECT_EQ(numCalls, 2);

  // `moveOrClone` only calls the `chunkOperation` if it actually clones.
  numCalls = 0;
  EXPECT_EQ(table.moveOrClone(countCalls, 3), table);
  EXPECT_EQ(numCalls, 8);
  numCalls = 0;
  EXPECT_EQ(table.asStaticView<0>().moveOrClone(countCalls, 3), table);
  EXPECT_EQ(numCalls, 8);
  numCalls = 0;
  IdTable moved = std::move(clone).moveOrClone(countCalls, 3);
  EXPECT_EQ(moved, table);
  EXPECT_EQ(numCalls, 0);

  // Exceptions from the `chunkOperation` are propagated.
  auto throwException = []() { throw std::runtime_error{"cancelled"}; };
  EXPECT_THROW(table.clone(throwException), std::runtime_error);
}

// Check that we can completely instantiate `IdTable`s with a different value
// type and a different underlying storage.

template class columnBasedIdTable::IdTable<char, 0>;
template class columnBasedIdTable::IdTable<char, 0,
                                           VectorWithExtraConstructor<char>>;
