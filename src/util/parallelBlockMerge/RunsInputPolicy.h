// Copyright 2026 The QLever Authors, in particular:
//
// 2026 Johannes Kalmbach <kalmbach@cs.uni-freiburg.de>, UFR
//
// UFR = University of Freiburg, Chair of Algorithms and Data Structures
//
// You may not use this file except in compliance with the Apache 2.0 License,
// which can be found in the `LICENSE` file at the root of the QLever project.

#ifndef QLEVER_SRC_UTIL_PARALLELBLOCKMERGE_RUNSINPUTPOLICY_H
#define QLEVER_SRC_UTIL_PARALLELBLOCKMERGE_RUNSINPUTPOLICY_H

#include <cstddef>
#include <type_traits>

#include "backports/algorithm.h"
#include "backports/concepts.h"
#include "util/memorySize/MemorySize.h"

// The input policy of the block merge: the `InputConcept` that an input of the
// merge has to fulfill. For the terminology (runs, blocks, and chunks) see
// `util/parallelBlockMerge/ParallelBlockMerge.h`, which is the header to read
// first.
namespace ad_utility::parallelBlockMerge {

// The requirements of the `InputConcept` below, see there for the
// documentation.
//
// NOTE: The return types are spelled with the `std::is_..._v` traits and not
// with the corresponding `ql::concepts::...` concepts, because GCC 15.2.1
// rejects the latter inside this `CPP_requires` with "the value of
// `std::is_convertible_v<...>` is not usable in a constant expression ... used
// in its own initializer" (ad-freiburg/qlever#3367). Ubuntu's GCC 15.2.0,
// GCC 15.3.0, GCC 16 and Clang compile both spellings; the traits are
// equivalent here, because the entries of a `CPP_requires` only check that the
// expression is valid.
namespace detail {
// Extract `T::Block` if it exists, and `void` otherwise. This is needed so that
// the `InputConcept` below is a hard `false` (instead of a compilation error)
// for types without a nested `Block` type. Note that this requires a class
// template (and not simply a `CPP_requires` clause), because in C++17 mode the
// concepts are emulated via variable templates, for which SFINAE does not apply
// to the template arguments.
template <typename T, typename = void>
struct BlockTypeOrVoid {
  using type = void;
};

// ___________________________________________________________________________
template <typename T>
struct BlockTypeOrVoid<T, std::void_t<typename T::Block>> {
  using type = typename T::Block;
};

// ___________________________________________________________________________
template <typename T>
using BlockTypeOrVoidT = typename BlockTypeOrVoid<T>::type;

// The type of the output blocks of an input `T`: `T::OutputBlock` if the input
// declares it, else its `T::Block` (see `InputConcept` below), with the same
// `void` fallback as `BlockTypeOrVoid`.
template <typename T, typename = void>
struct OutputBlockType {
  using type = BlockTypeOrVoidT<T>;
};

// ___________________________________________________________________________
template <typename T>
struct OutputBlockType<T, std::void_t<typename T::OutputBlock>> {
  using type = typename T::OutputBlock;
};

// ___________________________________________________________________________
template <typename T>
using OutputBlockT = typename OutputBlockType<T>::type;

// Whether the chunks of a merge of the `Input` share the blocks that several
// of them need instead of reading them once per chunk (see
// `SharedInputBlocks`). An input opts into this via a static member
// `shareInputBlocksBetweenChunks` that is `true`. The chunks then only copy
// (and never move) the elements out of the blocks, so this is only meant for
// inputs whose elements are cheap to copy and whose blocks are expensive to
// read.
template <typename Input, typename = void>
constexpr bool sharesInputBlocks = false;

// ___________________________________________________________________________
template <typename Input>
constexpr bool sharesInputBlocks<
    Input, std::void_t<decltype(Input::shareInputBlocksBetweenChunks)>> =
    Input::shareInputBlocksBetweenChunks;

// Whether a chunk of a merge of the `Input` is merged recursively (see
// `RecursiveMerger.h`) instead of with a heap over the runs. An input opts into
// this via a static member function `areIdentical(a, b)` for two elements,
// which is a cheap check that may only return `true` if the elements are equal
// with respect to the comparator of the merge. The recursive merge pays off for
// inputs with very many runs whose elements are expensive to compare. It holds
// the complete input of a chunk in memory while it merges that chunk, so the
// chunks have to be small. It requires that the elements of a block are
// contiguous in memory, and that the input shares its blocks (see
// `sharesInputBlocks`).
template <typename Input, typename = void>
constexpr bool mergesChunksRecursively = false;

// ___________________________________________________________________________
template <typename Input>
constexpr bool mergesChunksRecursively<
    Input, std::void_t<decltype(Input::areIdentical(
               std::declval<const typename Input::Element&>(),
               std::declval<const typename Input::Element&>()))>> =
    sharesInputBlocks<Input>;
}  // namespace detail

template <typename T>
CPP_requires(
    InputConcept_,
    requires(const T& t, size_t runIdx, size_t blockIdx, size_t numElements,
             detail::OutputBlockT<T>& out,
             ql::ranges::range_reference_t<typename T::Block> el)(
        // The number of presorted runs.
        std::is_convertible_v<decltype(t.numRuns()), size_t>,
        // The number of blocks of a single run.
        std::is_convertible_v<decltype(t.numBlocks(runIdx)), size_t>,
        // The number of elements in a single block, available without I/O.
        std::is_convertible_v<decltype(t.numElementsInBlock(runIdx, blockIdx)),
                              size_t>,
        // The first and the last element of a single block, available without
        // I/O.
        std::is_convertible_v<decltype(t.firstElement(runIdx, blockIdx)),
                              typename T::Element>,
        std::is_convertible_v<decltype(t.lastElement(runIdx, blockIdx)),
                              typename T::Element>,
        // Get the block identified by the `runIdx` and the `blockIdx`. This is
        // the only operation that performs I/O, and it has to be thread-safe.
        std::is_convertible_v<decltype(t.getBlock(runIdx, blockIdx)),
                              typename T::Block>,
        // Create an empty output block, and append a single element to an
        // output block.
        std::is_same_v<decltype(t.makeEmptyBlock()), detail::OutputBlockT<T>>,
        // Reserve the memory for `numElements` elements in an output block.
        std::is_same_v<decltype(t.reserveBlock(out, numElements)), void>,
        std::is_same_v<decltype(t.appendToBlock(out, el)), void>,
        // The memory that a single element occupies.
        std::is_convertible_v<decltype(t.memorySizeOfElement(el)),
                              MemorySize>));

// The input policy of the merge. It abstracts a set of presorted runs
// (`numRuns()` many), each of which is split into blocks (`numBlocks(runIdx)`
// many for the run with the given index). The concatenation of all blocks of a
// single run is sorted with respect to the comparator of the merge, and no
// block is empty.
//
// The crucial property of this policy is that the number of elements
// (`numElementsInBlock`) as well as the first and the last element
// (`firstElement`/`lastElement`) of every block are available *without*
// performing any I/O. They typically come from cheap in-memory metadata. It is
// exactly this property that allows the blocks themselves to live compressed on
// disk: the merge can compute the boundaries of the independent chunks from the
// metadata alone and only then read (via the thread-safe `getBlock`) those
// blocks that a given chunk actually needs.
//
// IMPORTANT: There is deliberately no separate notion of a *key*. The merge
// splits on whole elements and applies the `Comparator` to them and only to
// them, so `firstElement(runIdx, blockIdx)` and `lastElement(runIdx, blockIdx)`
// have to be equivalent to the first and the last element of
// `getBlock(runIdx, blockIdx)`: the `Comparator` must not be able to
// distinguish them. `Element` need not be the value type of `Block` (it may for
// example be an owning type that corresponds to a proxy reference, or a type
// that only stores those parts of an element that the comparator looks at), it
// only has to be morally the same value. Anything weaker silently breaks the
// merge, because a chunk trims its first and its last input block by exactly
// these bounds, see `ChunkMerger`.
//
// `getBlock(runIdx, blockIdx)` returns the block itself. This is typically
// somewhat expensive, as it might perform I/O, decompression, etc.
//
// The remaining member functions describe how the *output* blocks are built:
// `makeEmptyBlock()` creates a fresh (empty) output block,
// `appendToBlock(block, el)` appends a single element to it, and
// `memorySizeOfElement(el)` reports how much memory that element occupies in an
// output block, so that the memory limit of an output block can be honored. The
// output blocks are of the type `T::Block` by default; an input whose output
// blocks are of a different type than its input blocks (for example because the
// merge combines equal elements, see `appendToBlock`) declares that type as
// `T::OutputBlock`, which is then also the type that the merge yields.
// `reserveBlock(block, numElements)` reserves the memory for `numElements`
// elements in an (empty) output block. If the number of elements per output
// block is bounded (see `OutputBlockSize`), the merge calls it for every new
// output block, so that the block is allocated once instead of growing in
// several steps. An input for which this is not meaningful can implement it as
// a no-op.
//
// All member functions must be `const` and thread-safe. This is what makes the
// chunks of a merge independent of each other not only in principle, but also
// in practice: a merge that distributes them over several threads calls these
// functions from all of those threads at the same time.
template <typename T>
CPP_concept InputConcept =
    ql::ranges::random_access_range<detail::BlockTypeOrVoidT<T>> &&
    ql::ranges::sized_range<detail::BlockTypeOrVoidT<T>> &&
    CPP_requires_ref(InputConcept_, T);

}  // namespace ad_utility::parallelBlockMerge

#endif  // QLEVER_SRC_UTIL_PARALLELBLOCKMERGE_RUNSINPUTPOLICY_H
