// Copyright 2021, University of Freiburg,
// Chair of Algorithms and Data Structures.
// Author: Johannes Kalmbach (kalmbacj@informatik.uni-freiburg.de)

#ifndef QLEVER_CONCURRENTCACHE_H
#define QLEVER_CONCURRENTCACHE_H
#include <condition_variable>
#include <memory>
#include <mutex>
#include <utility>
#include <vector>

#include "backports/algorithm.h"
#include "backports/keywords.h"
#include "util/EnumSize.h"
#include "util/Forward.h"
#include "util/HashMap.h"
#include "util/Log.h"
#include "util/Synchronized.h"
#include "util/memorySize/MemorySize.h"

namespace ad_utility {

/** This exception is thrown if we are waiting for a computation result,
 * which is computed by a different thread and the computation in this
 * other thread fails.
 */
class WaitedForResultWhichThenFailedException : public std::exception {
  const char* what() const noexcept override {
    return "Waited for a result from another thread which then failed";
  }
};

// A strongly typed enum to differentiate the following cases:
// a result was stored in the cache, but not cachedPinned. A result was stored
// in the cache and cachedPinned, a result was not in the cache and therefore
// had to be computed.
enum struct CacheStatus {
  cachedNotPinned,
  cachedPinned,
  // TODO<RobinTF> Rename to notCached, the name is just confusing. Can
  // potentially be merged with notInCacheAndNotComputed.
  computed,
  notInCacheAndNotComputed
};
QLEVER_ENUM_SIZE(CacheStatus, 4);

// Convert a `CacheStatus` to a human-readable string. We mostly use it for
// JSON exports, so we use a hyphenated format.
constexpr std::string_view toString(CacheStatus status) {
  switch (status) {
    case CacheStatus::cachedNotPinned:
      return "cached_not_pinned";
    case CacheStatus::cachedPinned:
      return "cached_pinned";
    case CacheStatus::computed:
      return "computed";
    case CacheStatus::notInCacheAndNotComputed:
      return "not_in_cache_not_computed";
    default:
      throw std::runtime_error(
          "Unknown enum value was encountered in `toString(CacheStatus)`");
  }
}

// Given a `cache` and a `key` determine the corresponding `CacheStatus`.
// Note: `computed` in this case means "not contained in the cache".
template <typename Cache, typename Key>
CacheStatus getCacheStatus(const Cache& cache, const Key& key) {
  if (cache.containsPinned(key)) {
    return CacheStatus::cachedPinned;
  } else if (cache.containsNonPinned(key)) {
    return CacheStatus::cachedNotPinned;
  } else {
    return CacheStatus::computed;
  }
}

// The default `VariantTraits` of a `ConcurrentCache` (see below): every entry
// of the cache can only be found via exactly its own key.
struct NoCacheVariants {
  static constexpr bool hasVariants = false;
};

// The `VariantTraits` of a `ConcurrentCache` with variants must provide the
// following members. With variants, a key consists of a base key and a variant
// (for example, the cache key of a query result and the columns by which the
// result is sorted). A lookup of a key finds every entry with the same base key
// whose variant *satisfies* the variant of the key (for example, a result that
// is sorted by more columns than requested).
//
// - `static constexpr bool hasVariants = true;`
// - `BaseKey`: the type of the base key, must be hashable.
// - `static BaseKey baseKey(const Key& key)`: return the base key of a `key`.
// - `static bool satisfies(const Key& entryKey, const Key& requestedKey)`:
//   return `true` iff an entry that is stored under `entryKey` can be returned
//   for a lookup of `requestedKey`. It is only called for keys with the same
//   base key, and it has to be reflexive and transitive.
// - `static Key storageKey(const Key& requestedKey, const Value& value)`:
//   return the key under which the `value` that was computed for the
//   `requestedKey` is stored (for example, the `requestedKey` with the variant
//   replaced by the actual sort order of the `value`). The result must have the
//   same base key as the `requestedKey` and should satisfy it.

// Implementation details, do not call them from outside this module.
namespace ConcurrentCacheDetail {

/**
 * @brief A result of an expensive computation, that is only computed once
 * @tparam Value - The result type of the computation.
 *
 * Usage: Multiple threads who wait for the same computational result of type
 *        Value hold a pointer to this class. Exactly one of them actually
 *        computes the result and supplies it via the finish() method, or calls
 *        abort() to signal that the computation has failed. The other threads
 *        may only call getResult(). This call blocks, until finish() or
 *        abort() is called from the computing threads. If the result is
 *        aborted, the call to getResult() will throw an
 *        WaitedForResultWhichThenFailedException
 *
 *       This class is thread-safe
 */
template <typename Value>
class ResultInProgress {
 public:
  ResultInProgress() = default;

  // Distribute the computation results to all the threads that at some point
  // have called or will call getResult(). Check that none of the other threads
  // waiting for the result have already finished or were aborted.
  void finish(std::shared_ptr<Value> result) {
    std::unique_lock lockGuard(_mutex);
    AD_CONTRACT_CHECK(_status == Status::IN_PROGRESS);
    _status = Status::FINISHED;
    _result = std::move(result);
    lockGuard.unlock();
    _conditionVariable.notify_all();
  }

  // Signal the failure of the computation to all the threads that at some point
  // have called or will call getResult().
  // If the total number of calls to finish() or abort() exceeds 1, the program
  // will terminate.
  void abort() {
    AD_CONTRACT_CHECK(_status == Status::IN_PROGRESS);
    std::unique_lock lockGuard(_mutex);
    _status = Status::ABORTED;
    lockGuard.unlock();
    _conditionVariable.notify_all();
  }

  // Wait for another thread to finish the computation and obtain the result.
  // If the computation is aborted, this function throws an
  // AbortedInOtherThreadException
  std::shared_ptr<const Value> getResult() {
    std::unique_lock uniqueLock(_mutex);
    _conditionVariable.wait(uniqueLock,
                            [this] { return _status != Status::IN_PROGRESS; });
    if (_status == Status::ABORTED) {
      throw WaitedForResultWhichThenFailedException{};
    }
    return _result;
  }

 private:
  enum class Status { IN_PROGRESS, FINISHED, ABORTED };
  std::shared_ptr<const Value> _result;
  // See this SO answer for why mutable is ok here
  // https://stackoverflow.com/questions/3239905/c-mutex-and-const-correctness
  mutable std::condition_variable _conditionVariable;
  mutable std::mutex _mutex;
  Status _status = Status::IN_PROGRESS;
};
}  // namespace ConcurrentCacheDetail

/**
 * @brief Makes sure that an expensive, deterministic computation result is
 * reused, if it is already cached or currently being computed by another
 * thread. Also allows transparent access to the underlying cache.
 * @tparam Cache The underlying cache type. The cache implementations from the
 *         ad_utility namespace all fulfill the requirements.
 * @tparam VariantTraits Either `NoCacheVariants` (the default), s.t. an entry
 *         can only be found via exactly its own key, or traits with the
 *         interface that is documented above `ConcurrentCache`, s.t. a lookup
 *         can also return an entry with a different key that satisfies the
 *         requested key (for example, a query result in a different sort
 *         order). All the functions below that take a `key` then return an
 *         entry that satisfies the `key`.
 */
template <typename Cache, typename VariantTraits = NoCacheVariants>
class ConcurrentCache {
 public:
  using Value = typename Cache::value_type;
  using Key = typename Cache::key_type;

  ConcurrentCache() = default;
  /// Constructor: all arguments are forwarded to the underlying cache type.
  CPP_template(typename CacheArg, typename... CacheArgs)(requires(
      !ql::concepts::same_as<ConcurrentCache, ql::remove_cvref_t<CacheArg>>))
  ConcurrentCache(CacheArg&& cacheArg, CacheArgs&&... cacheArgs)
      : _cacheAndInProgressMap{AD_FWD(cacheArg), AD_FWD(cacheArgs)...} {}

  struct ResultAndCacheStatus {
    std::shared_ptr<const Value> _resultPointer;
    CacheStatus _cacheStatus;
  };

 public:
  /**
   * @brief Obtain the result of an expensive computation. Do not recompute the
   * result if it is cached or currently being computed by another thread.
   * @param key  A key that can uniquely identify a computation. For equal keys,
   * the associated computeFunctions must yield the same results. With
   * variants, a cached entry that satisfies the `key` is returned, and only a
   * computation for exactly the same `key` is waited for.
   * @param computeFunction The actual computation. If the result has to be
   * computed, computeFunction() is called.
   * @param onlyReadFromCache If true, then the result will only be returned if
   * it is contained in the cache. Otherwise `nullptr` with a cache status of
   * `notInCacheNotComputed` will be returned.
   * @param suitableForCache Predicate function that will be applied to newly
   * computed value to check if it is suitable for caching. Only if it returns
   * true the result will be cached.
   * @return A `ResultAndCacheStatus` shared_ptr to the computation result.
   *
   */
  CPP_template_2(typename ComputeFuncT, typename SuitabilityFuncT)(
      requires InvocableWithConvertibleReturnType<ComputeFuncT, Value> &&
      InvocableWithConvertibleReturnType<SuitabilityFuncT, bool, const Value&>)
  ResultAndCacheStatus
      computeOnce(const Key& key, const ComputeFuncT& computeFunction,
                  bool onlyReadFromCache,
                  const SuitabilityFuncT& suitableForCache) {
    return computeOnceImpl(false, key, computeFunction, onlyReadFromCache,
                           suitableForCache);
  }

  /// Similar to computeOnce, with the following addition: After the call
  /// completes, the result will be pinned in the underlying cache.
  CPP_template_2(typename ComputeFuncT, typename SuitabilityFuncT)(
      requires InvocableWithConvertibleReturnType<ComputeFuncT, Value> &&
      InvocableWithConvertibleReturnType<SuitabilityFuncT, bool, const Value&>)
  ResultAndCacheStatus
      computeOncePinned(const Key& key, const ComputeFuncT& computeFunction,
                        bool onlyReadFromCache,
                        const SuitabilityFuncT& suitedForCache) {
    return computeOnceImpl(true, key, computeFunction, onlyReadFromCache,
                           suitedForCache);
  }

  // If the result is contained in the cache, read and return it. Otherwise,
  // compute it, but do not store it in the cache. The interface is the same as
  // for the above two functions, therefore some of the arguments are unused.
  CPP_template_2(typename ComputeFuncT, typename SuitabilityFuncT)(
      requires InvocableWithConvertibleReturnType<ComputeFuncT, Value> &&
      InvocableWithConvertibleReturnType<SuitabilityFuncT, bool, const Value&>)
  ResultAndCacheStatus computeButDontStore(
      const Key& key, const ComputeFuncT& computeFunction,
      bool onlyReadFromCache,
      [[maybe_unused]] const SuitabilityFuncT& suitedForCache) {
    {
      auto lockPtr = _cacheAndInProgressMap.wlock();
      if (const Key* entryKey = findEntry(*lockPtr, key)) {
        return {lockPtr->_cache[*entryKey], CacheStatus::cachedNotPinned};
      }
    }
    if (onlyReadFromCache) {
      return {nullptr, CacheStatus::notInCacheAndNotComputed};
    }
    auto value = std::make_shared<Value>(computeFunction());
    return {std::move(value), CacheStatus::computed};
  }

  // Insert `value` (which was computed for the `key`) into the cache, unless
  // an entry is already present that satisfies the key under which the `value`
  // would be stored (without variants, this is the `key` itself, see
  // `insertIfNotPresent` for details). In case `pinned` is true and such an
  // entry is already present, the existing entry is pinned in case it is not
  // pinned yet.
  void tryInsertIfNotPresent(bool pinned, const Key& key,
                             std::shared_ptr<Value> value) {
    auto lockPtr = _cacheAndInProgressMap.wlock();
    insertIfNotPresent(*lockPtr, pinned, key, std::move(value));
  }

  /// Clear the cache (but not the pinned entries)
  void clearUnpinnedOnly() {
    auto lockPtr = _cacheAndInProgressMap.wlock();
    lockPtr->_cache.clearUnpinnedOnly();
    pruneVariantIndex(*lockPtr);
  }

  /// Clear the cache, including the pinned entries.
  void clearAll() {
    auto lockPtr = _cacheAndInProgressMap.wlock();
    lockPtr->_cache.clearAll();
    lockPtr->_variantIndex.clear();
    lockPtr->_numKeysInVariantIndex = 0;
  }

  /// Delete elements from the unpinned part of the cache of total size
  /// at least `size`;
  bool makeRoomAsMuchAsPossible(MemorySize size) {
    auto lockPtr = _cacheAndInProgressMap.wlock();
    bool result = lockPtr->_cache.makeRoomAsMuchAsPossible(size);
    pruneVariantIndex(*lockPtr);
    return result;
  }

  /// The number of non-pinned entries in the cache
  auto numNonPinnedEntries() const {
    return _cacheAndInProgressMap.wlock()->_cache.numNonPinnedEntries();
  }

  /// The number of pinned entries in the underlying cache
  auto numPinnedEntries() const {
    return _cacheAndInProgressMap.wlock()->_cache.numPinnedEntries();
  }

  /// Total size of the non-pinned entries in the cache (the unit depends on
  /// the cache's configuration)
  auto nonPinnedSize() const {
    return _cacheAndInProgressMap.wlock()->_cache.nonPinnedSize();
  }

  /// Total size of the non-pinned entries in the cache (the unit depends on
  /// the cache's configuration)
  auto pinnedSize() const {
    return _cacheAndInProgressMap.wlock()->_cache.pinnedSize();
  }

  /// only for testing: get access to the implementation
  auto& getStorage() { return _cacheAndInProgressMap; }

  // Return `true` iff the cache (not the computations in progress) contains an
  // entry that satisfies the `key`. Used for testing.
  bool cacheContains(const Key& k) {
    auto lockPtr = _cacheAndInProgressMap.wlock();
    return findEntry(*lockPtr, k) != nullptr;
  }

  // If the cache contains an entry that satisfies the `key`, return the
  // corresponding value and cache status (which will always be `pinned` or
  // `not-pinned` in this case). Otherwise, return `std::nullopt`.
  std::optional<ResultAndCacheStatus> getIfContained(const Key& key) {
    auto lockPtr = _cacheAndInProgressMap.wlock();
    const Key* entryKey = findEntry(*lockPtr, key);
    if (entryKey == nullptr) {
      return std::nullopt;
    }
    auto& cache = lockPtr->_cache;
    // The result is in the cache, simply return it.
    return ResultAndCacheStatus{cache[*entryKey],
                                getCacheStatus(cache, *entryKey)};
  }

  // These functions set the different capacity/size settings of the cache
  void setMaxSize(MemorySize maxSize) {
    _cacheAndInProgressMap.wlock()->_cache.setMaxSize(maxSize);
  }
  void setMaxNumEntries(size_t maxNumEntries) {
    _cacheAndInProgressMap.wlock()->_cache.setMaxNumEntries(maxNumEntries);
  }
  void setMaxSizeSingleEntry(MemorySize maxSize) {
    _cacheAndInProgressMap.wlock()->_cache.setMaxSizeSingleEntry(maxSize);
  }

  MemorySize getMaxSize() const {
    return _cacheAndInProgressMap.wlock()->_cache.getMaxSize();
  }
  MemorySize getMaxSizeSingleEntry() const {
    return _cacheAndInProgressMap.wlock()->_cache.getMaxSizeSingleEntry();
  }

 private:
  using ResultInProgress = ConcurrentCacheDetail::ResultInProgress<Value>;

  static constexpr bool hasVariants = VariantTraits::hasVariants;

  // The key of the `_variantIndex` below. Without variants, the index is never
  // used.
  template <typename Traits, bool = Traits::hasVariants>
  struct BaseKeyOf {
    using type = Key;
  };
  template <typename Traits>
  struct BaseKeyOf<Traits, true> {
    using type = typename Traits::BaseKey;
  };
  using BaseKey = typename BaseKeyOf<VariantTraits>::type;

  // We hold a cache, and a hashtable in which we store all the computations
  // that are currently in progress (only finished results are added to the
  // cache)
  struct CacheAndInProgressMap {
    Cache _cache;
    // Values that are currently being computed. The bool tells us whether this
    // result will be pinned in the cache. With variants, a computation is
    // registered under the requested key, not under its storage key (which is
    // only known after the computation).
    HashMap<Key, std::pair<bool, std::shared_ptr<ResultInProgress>>>
        _inProgress;
    // Only used with variants: for each base key, the keys of the entries of
    // the `_cache` with this base key. The `_cache` evicts entries without
    // notice, so this may also contain keys that are no longer in the
    // `_cache`. These are removed when they are encountered by a lookup and
    // by `pruneVariantIndex`.
    HashMap<BaseKey, std::vector<Key>> _variantIndex;
    // The total number of keys in the `_variantIndex`.
    size_t _numKeysInVariantIndex = 0;

    CacheAndInProgressMap() = default;
    CPP_template_2(typename Arg, typename... Args)(requires(
        !ql::concepts::same_as<ql::remove_cvref_t<Arg>, CacheAndInProgressMap>))
    QL_EXPLICIT(sizeof...(Args) > 0)
    CacheAndInProgressMap(Arg&& arg, Args&&... args)
        : _cache{AD_FWD(arg), AD_FWD(args)...} {}
  };

  // make the whole class thread-safe by making all the data members thread-safe
  using SyncCache = ad_utility::Synchronized<CacheAndInProgressMap, std::mutex>;

  // Return a pointer to the key of an entry of the cache that satisfies the
  // `key`, or `nullptr` if there is no such entry. Without variants, this is
  // the `key` itself. The pointer stays valid until the `_variantIndex` of the
  // `storage` (or the `key`) is modified. Assume that the caller holds the lock
  // on the `storage`.
  static const Key* findEntry(CacheAndInProgressMap& storage, const Key& key) {
    if constexpr (!hasVariants) {
      return storage._cache.contains(key) ? &key : nullptr;
    } else {
      auto it = storage._variantIndex.find(VariantTraits::baseKey(key));
      if (it == storage._variantIndex.end()) {
        return nullptr;
      }
      auto& keys = it->second;
      storage._numKeysInVariantIndex -= eraseEvictedKeys(storage, keys);
      if (keys.empty()) {
        storage._variantIndex.erase(it);
        return nullptr;
      }
      auto match = ql::ranges::find_if(keys, [&key](const Key& entryKey) {
        return VariantTraits::satisfies(entryKey, key);
      });
      return match == keys.end() ? nullptr : &*match;
    }
  }

  // Remove the `keys` (which are part of the `_variantIndex` of the `storage`)
  // whose entries the cache has evicted, and return the number of removed keys.
  // Assume that the caller holds the lock on the `storage`.
  static size_t eraseEvictedKeys(CacheAndInProgressMap& storage,
                                 std::vector<Key>& keys) {
    return ql::erase_if(keys, [&storage](const Key& entryKey) {
      return !storage._cache.contains(entryKey);
    });
  }

  // Remove all the keys from the `_variantIndex` of the `storage` whose entries
  // are no longer contained in the `_cache`. Assume that the caller holds the
  // lock on the `storage`.
  static void pruneVariantIndex(CacheAndInProgressMap& storage) {
    if constexpr (hasVariants) {
      size_t numKeys = 0;
      for (auto& [baseKey, keys] : storage._variantIndex) {
        eraseEvictedKeys(storage, keys);
        numKeys += keys.size();
      }
      ql::erase_if(storage._variantIndex,
                   [](const auto& entry) { return entry.second.empty(); });
      storage._numKeysInVariantIndex = numKeys;
    }
  }

  // Delete the operation with the key from the hash map of the operations
  // that are in progress, and add it to the cache using the computationResult
  // (unless an equivalent entry is already present, see the NOTE below and
  // `insertIfNotPresent`). Will crash if the key cannot be found in the hash
  // map.
  void moveFromInProgressToCache(Key key,
                                 std::shared_ptr<Value> computationResult) {
    // Obtain a lock for the whole operation, making it atomic.
    auto lockPtr = _cacheAndInProgressMap.wlock();
    AD_CONTRACT_CHECK(lockPtr->_inProgress.contains(key));
    bool pinned = lockPtr->_inProgress[key].first;
    // NOTE: The key might already be present in the cache: If a computation
    // finishes with a result that is unsuitable for caching, it deregisters
    // the key without inserting and signals a null result, whereupon a thread
    // that was waiting for it computes the result itself and inserts it via
    // `tryInsertIfNotPresent` (see `computeOnceImpl`). The same can happen via
    // direct calls to `tryInsertIfNotPresent` (this is how lazy results are
    // cached once they have been fully consumed). A thread that started a
    // fresh computation of the same key in that window ends up here with the
    // key already inserted. Hence the `insertIfNotPresent` instead of an
    // unconditional insert. With variants, a computation of a different key
    // can also have inserted an entry that satisfies the `key`.
    insertIfNotPresent(*lockPtr, pinned, key, std::move(computationResult));
    lockPtr->_inProgress.erase(key);
  }

  // Insert `value`, which was computed for the `key`, into the cache of the
  // `storage`. Without variants, it is stored under the `key` unless the `key`
  // is already present. With variants, it is stored under its storage key (see
  // the `VariantTraits`) unless an entry that satisfies the storage key is
  // already present. The entries that the storage key satisfies are now
  // redundant and are replaced by the new entry, which is pinned if one of them
  // was pinned. As a consequence, no entry of the cache satisfies another
  // entry with the same base key. Assume that the caller holds the lock on the
  // `storage`. If `pinned` is true and an entry already exists, pin the
  // existing entry.
  static void insertIfNotPresent(CacheAndInProgressMap& storage, bool pinned,
                                 const Key& key, std::shared_ptr<Value> value) {
    auto& cache = storage._cache;
    if constexpr (!hasVariants) {
      if (pinned) {
        if (!cache.containsAndMakePinnedIfExists(key)) {
          cache.insertPinned(key, std::move(value));
        }
      } else if (!cache.contains(key)) {
        cache.insert(key, std::move(value));
      }
    } else {
      // NOTE: If the `storageKey` doesn't satisfy the `key` (which violates
      // the contract of the `VariantTraits`), then the `value` is still
      // stored correctly, but it is not found by later lookups of the `key`.
      Key storageKey = VariantTraits::storageKey(key, *value);
      if (const Key* entryKey = findEntry(storage, storageKey)) {
        if (pinned) {
          cache.containsAndMakePinnedIfExists(*entryKey);
        }
        return;
      }
      // Replace the entries that the new entry makes redundant. The new entry
      // takes over their pins.
      auto& keys = storage._variantIndex[VariantTraits::baseKey(storageKey)];
      auto numErased = ql::erase_if(
          keys, [&cache, &storageKey, &pinned](const Key& entryKey) {
            if (!VariantTraits::satisfies(storageKey, entryKey)) {
              return false;
            }
            pinned = pinned || cache.containsPinned(entryKey);
            cache.erase(entryKey);
            return true;
          });
      storage._numKeysInVariantIndex -= numErased;
      if (pinned) {
        cache.insertPinned(storageKey, std::move(value));
      } else {
        cache.insert(storageKey, std::move(value));
      }
      // NOTE: If the value is too big for the cache, `insert` silently does
      // nothing. Then the `storageKey` is only removed from the index by a
      // later lookup or pruning.
      keys.push_back(std::move(storageKey));
      ++storage._numKeysInVariantIndex;
      // The cache evicts entries without notice, so prune the index from
      // time to time, s.t. its size stays proportional to the size of the
      // cache. The amortized cost of this is constant per insertion.
      if (storage._numKeysInVariantIndex >
          2 * (cache.numNonPinnedEntries() + cache.numPinnedEntries()) + 64) {
        pruneVariantIndex(storage);
      }
    }
  }

 private:
  // implementation for computeOnce (pinned and normal variant).
  CPP_template_2(typename ComputeFuncT, typename SuitabilityFuncT)(
      requires InvocableWithConvertibleReturnType<ComputeFuncT, Value> &&
      InvocableWithConvertibleReturnType<SuitabilityFuncT, bool, const Value&>)
  ResultAndCacheStatus
      computeOnceImpl(bool pinned, const Key& key,
                      const ComputeFuncT& computeFunction,
                      bool onlyReadFromCache,
                      const SuitabilityFuncT& suitableForCache) {
    using std::make_shared;
    using std::shared_ptr;
    bool mustCompute;
    shared_ptr<ResultInProgress> resultInProgress;
    // first determine whether we have to compute the result,
    // this is done atomically by locking the storage for the whole time
    {
      auto lockPtr = _cacheAndInProgressMap.wlock();
      auto& cache = lockPtr->_cache;
      if (const Key* entryKey = findEntry(*lockPtr, key)) {
        // the result is in the cache, simply return it.
        const auto cacheStatus = getCacheStatus(cache, *entryKey);
        if (pinned) {
          cache.containsAndMakePinnedIfExists(*entryKey);
        }
        return {cache[*entryKey], cacheStatus};
      } else if (onlyReadFromCache) {
        return {nullptr, CacheStatus::notInCacheAndNotComputed};
      } else if (lockPtr->_inProgress.contains(key)) {
        // the result is not cached, but someone else is computing it.
        // it is important, that we do not immediately call getResult() since
        // this call blocks and we currently hold a lock.

        // if we want to pin the result, but the computing thread doesn't,
        // inform them about this
        lockPtr->_inProgress[key].first |= pinned;
        mustCompute = false;
        // store a handle to the computation.
        resultInProgress = lockPtr->_inProgress[key].second;
      } else {
        // we are the first to compute this result, setup a blank
        // result to which we can write.
        mustCompute = true;
        resultInProgress = make_shared<ResultInProgress>();
        lockPtr->_inProgress[key] = std::pair(pinned, resultInProgress);
      }
    }  // release the lock, it is not required while we are computing
    if (mustCompute) {
      AD_LOG_TRACE << "Not in the cache, need to compute result" << std::endl;
      try {
        // The actual computation
        shared_ptr<Value> result = make_shared<Value>(computeFunction());
        if (suitableForCache(*result)) {
          moveFromInProgressToCache(key, result);
          // Signal other threads who are waiting for the results.
          resultInProgress->finish(result);
        } else {
          AD_CONTRACT_CHECK(!pinned);
          _cacheAndInProgressMap.wlock()->_inProgress.erase(key);
          resultInProgress->finish(nullptr);
        }
        // result was not cached
        return {std::move(result), CacheStatus::computed};
      } catch (...) {
        // Other threads may try this computation again in the future
        _cacheAndInProgressMap.wlock()->_inProgress.erase(key);
        // Result computation has failed, signal the other threads,
        resultInProgress->abort();
        throw;
      }
    } else {
      // someone else is computing the result, wait till it is finished and
      // return the result, we do not count this case as "cached" as we had to
      // wait.
      auto resultPointer = resultInProgress->getResult();
      if (!resultPointer) {
        // Fallback computation
        auto mutablePointer = make_shared<Value>(computeFunction());
        if (suitableForCache(*mutablePointer)) {
          tryInsertIfNotPresent(pinned, key, mutablePointer);
        } else {
          AD_CONTRACT_CHECK(!pinned);
        }
        resultPointer = std::move(mutablePointer);
      }
      return {std::move(resultPointer), CacheStatus::computed};
    }
  }

  // Data members
  SyncCache _cacheAndInProgressMap;  // the data storage
};
}  // namespace ad_utility

#endif  // QLEVER_CONCURRENTCACHE_H
