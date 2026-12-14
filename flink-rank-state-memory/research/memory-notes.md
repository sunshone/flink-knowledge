# GFV Rank / Top-N 算子族状态后端内存模型 —— 源码锚点笔记

> 范围：velox `rank-firstn` 分支（`/root/gfv/repos/velox`，HEAD `ffe5879ed`）、velox4j `rank-firstn`、gluten `rank-firstn`（经 `git show` 读取）、原生 Flink `release-1.19`。
> 约定：锚点形如 `path:line-range`，path 省略仓库根前缀（velox 路径相对 `/root/gfv/repos/velox/`，Flink 相对 `/root/gfv/repos/flink/`）。
> 本笔记只陈述已对照源码核实的结论；未核实项统一列在最后一节。

---

## 0. 总览（一张表看清三类算子每个分区键持有什么）

| 算子 | 状态句柄（唯一） | 每 key 的持久状态内容 | 每 key 的缓存条目 | 缓存淘汰是否丢事实 |
|---|---|---|---|---|
| Top-1 `FastTop1Ranker` | `TypedValueState<VoidNamespace, char*>`，名 `rank-top-1` | 1 个容器行指针（行本体在 operator 的 `RowContainer`） | `Top1Entry{const char* row}`（1 指针） | 否：状态是事实源，下次触达重放 |
| Top-N `AppendOnlyTopNRanker` | `TypedListState<VoidNamespace, char*>`，名 `rank-top-n` | `std::vector<shared_ptr<const void>>`，每元素经 `make_shared<const char*>` 装箱后装 `char*` 行指针；长度 ≤ rankEnd | `std::multiset<const char*, SortKeyLess>`，每行一个红黑树节点 | 否：list 状态是事实源，`CachePin` 未命中时重放 |
| FirstN `AppendOnlyFirstNRanker` | `TypedValueState<VoidNamespace, shared_ptr<int64_t>>`，名 `rank-first-n-counter` | 1 个 `shared_ptr<int64_t>` 计数器 | 无缓存 | 不适用 |

- 三个句柄的注册锚点：`velox/experimental/stateful/rank/FastTop1Ranker.cpp:40-55`、`AppendOnlyTopNRanker.cpp:54-67`、`AppendOnlyFirstNRanker.cpp:42-60`。
- 三个类共享同一个 `AbstractTopNRanker` 基类、同一个 `RowContainer`（行存储）、同一个 `HeapKeyedStateBackend`（operator 私有）。
- FirstN **不持久保存任何行**：发出的一行是瞬态容器行，批边界回收（`AppendOnlyFirstNRanker.cpp:81-99`）。

---

## 1. 共享框架结构（三个算子相同）

### 1.1 结构清单

| # | 结构 | 类型 | 拥有者 | 创建于 | 销毁于 | 内容 | 谁指向它 |
|---|---|---|---|---|---|---|---|
| S1 | operator 行存储 | `exec::RowContainer`（2 参构造：全部输入列作为 nullable key 列） | `AbstractTopNRanker::container_` | `initialize()`，`AbstractTopNRanker.cpp:231-233` | `close()` 的 `container_.reset()`，`AbstractTopNRanker.cpp:356` | 每行 = 定长部分 + `StringView`（≤12 字节内联，否则指向 string heap）；string heap 是 `HashStringAllocator` | 状态条目的 `char*`、缓存条目、`TopNBuffer` 节点、`emissions_`、`pendingErases_` 全是裸指针指向它 |
| S2 | 行存储的变长堆 | `HashStringAllocator`（`RowContainer::stringAllocator_`） | S1 | S1 构造时，`RowContainer.cpp:147` | S1 析构（`clear()`→`stringAllocator_->clear()`，`RowContainer.cpp:1031`） | 带 Header 的块 + 空闲链表 | 行内 `StringView` 指向其中 |
| S3 | 行存储的定长行池 | `memory::AllocationPool rows_` | S1 | `RowContainer.cpp:149` | `RowContainer.cpp:1030` | 16 页起的一次 `Allocation`，超过 256KB 阈值后改为 huge-page 连续分配（`AllocationPool.h:112-113`、`AllocationPool.cpp:92-135`） | 行指针指向其中 |
| S4 | operator 私有 keyed backend | `HeapKeyedStateBackend` | `AbstractTopNRanker::rankBackend_`（基类槽 `keyedBackend_` 故意留空） | `initializeStateBackend()`，`AbstractTopNRanker.cpp:243` | `close()`：`rankBackend_->close()` 再 `reset()`，`AbstractTopNRanker.cpp:352-355` | key space + `StateRegistry` | `keySelector_`、三个 typed state 句柄 |
| S5 | key space（key 表） | `HeapStateKeySpace` | S4 | S4 构造，`HeapKeyedStateBackend.h:79-82`；内部构造 `HeapStateKeySpace.h:249-320` | S4 `onClose()` → `keySpace_.reset()`，`HeapKeyedStateBackend.h:357-361` | `exec::HashTable<false>`（含自己的 key `RowContainer`：key 列 + 尾部 BIGINT 引用计数列）、稳定哈希器、key ops、key serializer、`dirtyRows_` | `StateKeyHandle.handle` = key 行地址 |
| S6 | key 选择器 | `KeySelector` | `AbstractTopNRanker::keySelector_` | `AbstractTopNRanker.cpp:246-247` | `close()` 的 `keySelector_.reset()`，`AbstractTopNRanker.cpp:346` | `ProbeResult result_`（`distinctKeys/distinctOf/repRow` + `scratch`）、`keys_`（每输入行一个 `StateKeyHandle`） | `rankBackend_->keySpace()` 原始指针（`KeySelector.h:148`） |
| S7 | 每客户端 probe scratch | `HeapStateKeySpace::HeapProbeScratch` | 存在 S6 的 `result_.scratch`（shared_ptr） | 首次 `probe()`，`HeapStateKeySpace.h:631-636` | S6 析构 | `exec::HashLookup`（hashes/hits/newGroups）、`raw_vector<uint64_t> stableHashes`、`unordered_map<const char*, vector_size_t> rowToDistinct` | S5 在 probe 期间借用 |
| S8 | 状态表（每状态名一张） | `StateTable<S>`（按 key group 分桶） | 对应 `Heap*StateStorage`（经 shared_ptr） | `registerState()` → `getOrCreate*StateStorage`，`HeapKeyedStateBackend.h:219-252` | registry `clear()` 后随最后一个外部引用释放，`HeapKeyedStateBackend.h:358`、`StateRegistry.h:103-107` | `std::vector<StateMap<S>> buckets_`，桶数 = 本 subtask 的 key group 数 | storage → table → 桶 → 条目 |
| S9 | 每 key group 一张 map | `StateMap<S>`（`CopyOnWriteStateMap` 的 C++ 移植） | S8 | `StateTable` 构造时一次性全部创建，`StateTable.h:43-52` | S8 析构 | `primaryTable_`（默认容量 128 个 `shared_ptr<StateMapEntry>` 槽，`StateMap.h:119-148`）、增量 rehash 表、版本集合 | S8 的 `buckets_[keyGroup - startKeyGroup_]` |
| S10 | 状态条目 | `StateMapEntry<S>` | S9 的桶链 | `addNewStateMapEntry`，`StateMap.h:442-465` | `remove` 后最后一个 `shared_ptr` 释放 | `key_`（`StateKeyHandle` 值拷贝）、`shared_ptr<const Namespace> namespace_`（VoidNamespace 单例）、`state_`、`hash_`、`next_`、两个版本号 | 桶头或前驱 `next_` |
| S11 | 状态值 | Top-1：`shared_ptr<const void>` 别名 `char*` 的装箱（`make_shared<const char*>`）；Top-N：`shared_ptr<std::vector<shared_ptr<const void>>>`；FirstN：`shared_ptr<const void>` 别名 `shared_ptr<int64_t>` | S10 的 `state_` | `eraseType`，`TypeSerializer.h:77-84`；Top-N 的 list 在 `getOrCreate`，`HeapStateStorage.h:231-240` | 随 S10 | 见第 2 节 | — |
| S12 | typed state 句柄 | `TypedValueState` / `TypedListState` | 算子成员 `valueState_` / `listState_` / `counterState_`（shared_ptr） | `registerState()` | 派生类 `close()` 的 `*.reset()`（`FastTop1Ranker.cpp:100`、`AppendOnlyTopNRanker.cpp:87`、`AppendOnlyFirstNRanker.cpp:106`） | 仅 1 个 `shared_ptr<ValueStateStorage/ListStateStorage>`（`TypedState.h:166,216`） | → storage（S8 的拥有者） |
| S13 | key 行 | key `RowContainer` 的一行（`HashTable<false>::rows_`） | S5 | probe 未命中时由 `HashTable::groupProbe` 插入，`registerNewRows` 把它放上 `dirtyRows_` 并置引用计数 0，`HeapStateKeySpace.h:547-554` | `advance()` 对引用计数仍为 0 的行调 `eraseKey` → `hashTable_->erase`，`HeapStateKeySpace.h:511-521,537-540` | key 列各值 + 尾部 int64 引用计数（跨所有状态的条目数） | `StateKeyHandle.handle`、S10 的 `key_` |
| S14 | LRU 缓存 | `SimpleLRUCache<std::string, Top1Entry>` 或 `SimpleLRUCache<std::string, Buffer>` | 算子成员 `cache_`（unique_ptr） | `registerState()`，`FastTop1Ranker.cpp:54`、`AppendOnlyTopNRanker.cpp:66` | 派生类 `close()` 的 `cache_.reset()` | `F14FastMap<Key, Element*> keys_`、侵入式 `lruList_`、`expireList_`（本用法 expire=0 不用） | 仅算子 |
| S15 | 缓存条目 | `SimpleLRUCache::Element` | S14 | `addInternal` 的 `new Element`，`SimpleLRUCache.h:318-333` | `freeEntry` 的 `delete e->value; delete e`，`SimpleLRUCache.h:384-395` | `Key key`（std::string 序列化 key）、`Value* value`、`size`、`numPins`、两个侵入钩子 | `keys_` 的 value 指向它；`lruList_` 链接它 |

### 1.2 关键事实（带锚点）

- **S1 的构造形态**：`RowContainer(node_->inputType()->children(), memoryPool())`（`AbstractTopNRanker.cpp:231-232`），2 参构造 → `nullableKeys=true`、无 accumulator、无 dependent、无 next/probed/normalizedKey（`RowContainer.h:271-287`）。因此**全部输入列都带 null 位**。
- **S4 不进 checkpoint 走查**：`rankBackend_` 与基类 `keyedBackend_` 是两个槽，`snapshotState()` 只走查 `ownedKeyedStateBackend()`（`StatefulOperator.cpp:354-361`），所以 rank 状态**从不被快照**（`AbstractTopNRanker.h:91-93` 注释、`AbstractTopNRanker.h:125-130`）。
- **S5 的 key 行带引用计数列**：`HashTable<false>` 以 `std::vector<TypePtr>{BIGINT()}` 作为 dependent 列构造（`HeapStateKeySpace.h:288-296`）；状态表在条目新增/删除时回调 `onEntryAdded/onEntryRemoved`（`StateMap.h:404-406,219-223`），计数归零把行推入 `dirtyRows_`（`HeapStateKeySpace.h:489-500`）。
- **S9 默认容量 128 桶、每 key group 一张**：`DEFAULT_CAPACITY 128`（`StateMap.h:119`）；`StateTable` 构造时 `buckets_(numKeyGroups)` 并逐个 `setObserver`（`StateTable.h:43-52`）。默认 `numKeyGroups=128`（`StateBackend.h:67,75`），即每张状态表一创建就有 128 个 map × 128 槽。
- **S13 "probe 即建行"**：任何被 probe 的 key 都会在 key 表里生一行（引用计数 0），若本批没有任何状态写入，批边界 `reclaim()` 把它删掉（`HeapStateKeySpace.h:542-554`）。
- **S6 每批重建 keys_**：`probe()` 每次 `keys_.clear(); keys_.reserve(numInput)`，逐行 push（`KeySelector.cpp:57-61`）。
- **S7 的 `rowToDistinct` 以行指针为身份去重**，不比较 key 内容（`HeapStateKeySpace.h:360-379`）。

---

## 2. 单个分区键的精确分配与指针链

### 2.1 Top-1（`FastTop1Ranker`）

每 key 的持久分配（行本体 + 5 个小对象）：

| 对象 | 分配点 | 大小量级 |
|---|---|---|
| key 行（S13） | `HashTable::groupProbe` 插入 | `fixedRowSize`(key 列) + 8 字节引用计数 |
| 容器行（S1） | `storeRow` → `container_->newRow()`，`FastTop1Ranker.cpp:68,85` | 见 3.3 |
| `StateMapEntry<shared_ptr<const void>>`（S10） | `StateMap::putEntry` → `addNewStateMapEntry`，`StateMap.h:403,449-457` | 1 个 `make_shared` |
| 装箱的 `char*`（S11）：`shared_ptr<const void>` 指向 `make_shared<const char*>(row)` | `eraseType`，`TypeSerializer.h:82`（经 `TypedValueState::update`，`TypedState.h:154`） | 1 个 `make_shared`（控制块 + 8 字节） |
| `Top1Entry`（缓存值） | `std::make_unique<Top1Entry>`，`FastTop1Ranker.cpp:118-120` | 8 字节 |
| `SimpleLRUCache::Element` | `new Element`，`SimpleLRUCache.h:318` | 含 `std::string key` 副本（`FastTop1Ranker.cpp:107` 的 `keyBytes_` 按值拷入 `addPinned`） |

指针链（状态表 → 行字节）：

```
FastTop1Ranker::valueState_ (shared_ptr<TypedValueState>)
  └─ storage_ ─► HeapValueStateStorage (S12→S8 的拥有者)
        └─ stateTable_ ─► StateTable<shared_ptr<const void>>   [HeapStateStorage.h:125]
              └─ buckets_[key.keyGroup() - startKeyGroup_]      [StateTable.h:115-117]
                    └─ StateMap::primaryTable_[hash & (size-1)] [StateMap.h:157-163]
                          └─ StateMapEntry (链表 next_)
                                ├─ key_.handle_ ─────► key 行 (S13, key 表 RowContainer 的一行)
                                ├─ namespace_ ───────► VoidNamespace 单例 (Namespace.h:121-125)
                                └─ state_ (shared_ptr<const void>) ─ static_pointer_cast<const char*>
                                      └─ *ptr = row ──► AbstractTopNRanker::container_ 的某行字节
```

缓存链（与状态链**并列**，不是嵌套）：

```
FastTop1Ranker::cache_ ─► SimpleLRUCache
  ├─ keys_[std::string keyBytes] ─► Element      [SimpleLRUCache.h:236,326]
  └─ lruList_ ─ (侵入链) ─► Element
        └─ value ─► Top1Entry{ const char* row }  ──► 同一个 container_ 行
```

- 缓存条目**不拥有任何东西**：`Top1Entry` 注释明确"the entry owns nothing"（`FastTop1Ranker.h:76-83`）。
- 写是 **write-through**：`valueState_->update` 与 `pin.entry().row = row` 相邻执行（`FastTop1Ranker.cpp:69-70,86-87`）。
- **替换时旧行的处理**：旧行 `prev` 被压入 `pendingErases_`（`FastTop1Ranker.cpp:88`），并且同一 `prev` 指针还被 `emit(prev, UPDATE_BEFORE)` 放进 `emissions_`（`:90`）；因此必须在输出物化**之后**才能 erase（见第 4 节）。

### 2.2 Top-N（`AppendOnlyTopNRanker`）

每 key 的持久分配：

| 对象 | 分配点 | 说明 |
|---|---|---|
| key 行（S13） | 同 2.1 | |
| ≤ rankEnd 个容器行（S1） | `storeRow`，`AppendOnlyTopNRanker.cpp:141,186` | 只有通过 `checkRange` 的行才 store |
| `StateMapEntry<shared_ptr<List>>`（S10） | 首次 `listState_->add` 时 | |
| `shared_ptr<List>`，`List = std::vector<shared_ptr<const void>>`（S11） | `HeapListStateStorage::getOrCreate` 的 `make_shared<List>()`，`HeapStateStorage.h:237-238` | |
| 每个行元素 1 个装箱 `shared_ptr<const void>`（`make_shared<const char*>`） | `eraseType`，`TypeSerializer.h:82`，经 `TypedListState::add`，`TypedState.h:203-205` | **每行 1 个独立堆分配** |
| 缓存值 `Buffer = std::multiset<const char*, SortKeyLess>` | `std::make_unique<Buffer>(ranker.sortKeyLess_)`，`AppendOnlyTopNRanker.cpp:105` | multiset 自身 1 个头节点 |
| multiset 每行 1 个红黑树节点 | `TopNBuffer::insert`，`TopNBuffer.h:81-83` | `TopNBuffer.h:75` 注释"one red-black node per stored row" |
| `SimpleLRUCache::Element` | 同 2.1 | |

**list 状态与 tree buffer 的关系**（两者**共享同一组行指针，零拷贝**）：

- `AppendOnlyTopNRanker.h:49-56`："every stored row is one container row ... shared by the state list, the tree buffer and the emissions - raw char* pointers, zero copies across the three holders"。
- 写入顺序：`storeRow` → `listState_->add` → `TopNBuffer::insert(buffer, row)`（`AppendOnlyTopNRanker.cpp:141-143`）。list 保持**到达顺序**（tie 顺序的事实源），tree 保持**排序键顺序**（`AppendOnlyTopNRanker.h:52-55`）。
- 缓存未命中时从 list 重放 tree：`for (stored : listState_->get(key, ns_)) TopNBuffer::insert(*buffer, stored)`（`AppendOnlyTopNRanker.cpp:105-108`）；`upper_bound` 插入保证 tie 按到达序（`TopNBuffer.h:78-83`）。
- 注意 `listState_->get` 返回的是 `std::vector<T>`（T=`char*`）**值拷贝**（`TypedState.h:188-201`），重放期间有一份临时 vector。

**离开窗口的行会发生什么**（三种离开路径，均"tree 删节点 + list 重写 + 行进 pendingErases_"）：

| 路径 | tree | list 状态 | 行存储 |
|---|---|---|---|
| 带行号/带 offset 的截断 `truncateOutOfWindow` | `buffer.erase(firstErased, end)`，`AppendOnlyTopNRanker.cpp:228-232` | `rewriteListState`：先 `remove` 再按 tree 顺序逐个 `add`（`:236-246`） | 每个越界行 `pendingErases_.push_back`（`:229-231`），批边界 `eraseRows` |
| 无行号淘汰 `processTopNWithoutRowNumber` | `buffer.erase(worstIt)`，`:196-198` | 同上 `rewriteListState` | `pendingErases_.push_back(last)`，`:200` |
| 被新行挤出但未越 rankEnd（带行号链的位移） | 不删除 | 不变 | 不删除（只是 rank 变化，发出 -U/+U） |

- `rewriteListState` 的 `remove` 触发 `onEntryRemoved`（key 引用计数 -1），紧接着的 `add` 触发 `onEntryAdded`（+1）；同批内归零又回升的 key 行在 `advance()` 的"去重后复核"中存活（`HeapStateKeySpace.h:505-521`）。
- 行存储的物理回收**只发生在批边界**：`container_->eraseRows(pendingErases_)`（`AbstractTopNRanker.cpp:326-330`）。

指针链：

```
AppendOnlyTopNRanker::listState_ ─► TypedListState ─ storage_ ─► HeapListStateStorage
  └─ stateTable_ ─► StateTable<shared_ptr<List>> ─ buckets_[kg] ─ StateMap ─ 桶 ─ StateMapEntry
        └─ state_ = shared_ptr<List>  ─► std::vector<shared_ptr<const void>>
              └─ [i] ─ static_pointer_cast<const char*> ─ *ptr = row ──► container_ 行字节
cache_ ─► SimpleLRUCache ─ keys_[keyBytes] ─ Element ─ value ─► Buffer(multiset<const char*>)
                                                              └─ 节点 ─► 同一组 container_ 行
```

### 2.3 FirstN（`AppendOnlyFirstNRanker`）

每 key 的持久分配：

| 对象 | 分配点 |
|---|---|
| key 行（S13） | 同 2.1 |
| `StateMapEntry<shared_ptr<const void>>`（S10） | 首次 `counterState_->update` |
| 装箱句柄：`eraseType(shared_ptr<int64_t>)` 对 shared_ptr **别名不装箱**（`TypeSerializer.h:79-80`），所以 `state_` 直接指向下面的对象 | `TypedState.h:154` |
| **每次递增都 `make_shared<int64_t>(currentRank)` 新建一个计数器对象**（不是就地写） | `AppendOnlyFirstNRanker.cpp:79` |

- 瞬态行：`storeRow(inputRow)` → `emit` → **无条件** `pendingErases_.push_back(row)`（`AppendOnlyFirstNRanker.cpp:87-99`）。即使 emit 被范围门丢弃，行照样存过也要回收（`:97-99`）。
- **没有缓存**：`AppendOnlyFirstNRanker.h:48`；`lruCapacity_` 虽在基类算出但不被消费（`AbstractTopNRanker.h:244-249`）。
- 无行指针进入状态，所以 close 顺序对 FirstN 没有悬垂风险（`AppendOnlyFirstNRanker.cpp:103-105`）。

指针链：

```
counterState_ ─► TypedValueState ─ HeapValueStateStorage ─ StateTable ─ StateMap ─ StateMapEntry
  └─ state_ (shared_ptr<const void>, 别名) ─► int64_t 计数器 (make_shared<int64_t>)
```

---

## 3. 尺寸与上限

### 3.1 缓存容量公式与单位

- 公式：`lruCapacity_ = max(1, cacheSize / rankEnd)`，`AbstractTopNRanker.cpp:170-175`（镜像 Flink `FastTop1Function.java:96`、`AppendOnlyTopNFunction.java:98` 的 `max(1, cacheSize / getDefaultTopNSize())`）。
- `cacheSize` 来自 Flink 配置 `table.exec.rank.topn-cache-size`，默认 10000（gluten `StreamExecRank.java:411` 读入；Flink 默认值 `ExecutionConfigOptions.java:501-504`）。
- **单位是 key 的个数**（不是字节、不是行数）：`addPinned(keyBytes_, raw, 1)` 每条目 size=1（`FastTop1Ranker.cpp:128-130`、`AppendOnlyTopNRanker.cpp:116-118`）；`AbstractTopNRanker.h:244-249` 注释"LRU key bound"。
- 例：Top-1（rankEnd=1）容量 = 10000 个 key；Top-N rankEnd=100 → 100 个 key。
- 容量对"钉住"的约束：`pinnedSize_ + size > maxSize_` 则 `addInternal` 失败（`SimpleLRUCache.h:310-312`）；本协议下同一时刻只有 1 个 pin，所以不可达（`FastTop1Ranker.cpp:122-127`）。

### 3.2 `SimpleLRUCache` 每 entry 的真实占用

- 官方估算："total space used per entry is roughly 2 * key_size + value_size + 30 bytes"（`SimpleLRUCache.h:147-150`）。
- 实际组成（按本用法）：`Element`（Key string 对象 + `Value*` + size_t + uint32 + size_t + 2 个侵入钩子，`SimpleLRUCache.h:204-212`）+ Key string 堆缓冲（序列化 key 字节，`FastTop1Ranker.cpp:107` 的 `keyBytes_` 再被 `addPinned` 按值移动进 `e->key`，`SimpleLRUCache.h:319`）+ F14Map 槽（`keys_.emplace`，`:326`）+ Value 堆对象（Top1Entry 8 字节 / multiset 头）+ Top-N 时 multiset 内每行一个节点。
- `curSize_`/`pinnedSize_` 只按 size 参数计数（这里恒为 1），**不反映字节**（`SimpleLRUCache.h:332,348,362`）。

### 3.3 `RowContainer` 每行的分配

- **定长部分** `fixedRowSize_`：各列 `typeKindSize` 之和（至少 `sizeof(void*)`，为空闲链表指针保留，`RowContainer.cpp:192-194`）+ null 位图（每列 1 位 + free 位 1 位，`:220-235`）+ 可变宽列存在时的 `uint32` 行大小字段（`:246-249`）；按 `alignment_` 向上取整（`:254`）。S1 全列 nullable，所以 null 位数 = 列数 + 1。
- **变长部分**：VARCHAR/VARBINARY 以 `StringView`（16 字节）存在行内，≤12 字节内联（`StringView.h:51,110-111`；`HashStringAllocator.h:189-195` 的 `copyMultipart` 内联分支直接赋值），超过则从 string heap 分配（`copyMultipartNoInline`，`HashStringAllocator.cpp:621-639`）。每个堆块前有 `Header`（`kHeaderSize = sizeof(Header)`，`HashStringAllocator.h:353`），最小分配 `kMinAlloc`（`:46-47`），超过 `kMaxAlloc`（页大小 3/4，`:50-51`）的块直接从 velox pool 分配。
- **string heap 的增长单位**：arena 以 `kUnitSize = 16 * page`（`HashStringAllocator.h:350`）为新 range 的单位。
- **定长行池的增长**：`AllocationPool` 每次新 run 至少 16 页（`AllocationPool.h:29`），`usedBytes_ ≥ 256KB` 后改为 huge-page 连续 mmap，大小为 `max(16 个 huge page, nextPowerOfTwo(used + hugePage))`，上限 512MB（`AllocationPool.h:112-113`、`AllocationPool.cpp:92-123`）。
- **`eraseRows` 不归还 pool**：被擦除的行被置 free 位并串入空闲链表（`nextFree(row)` 指针存放在行首 8 字节，`RowContainer.h:909,1016-1018`、`RowContainer.cpp:355-366`），`newRow` 优先复用（`RowContainer.cpp:295-299`）；string heap 的释放进入分配器自己的空闲链表（`HashStringAllocator.cpp:455-487`），只有"直接从 pool 分配"的大块才 `freeToPool`（`:450-454`）。因此 **`RowContainer` 的预留内存是高水位（只增不减），直到 `clear()`/析构**。
- `numRows()` 计的是累计分配数、从不收缩（`HeapStateKeySpace.h:404-409` 注释对此有说明），`eraseRows` 只减 `numRows_` 的增量计数并增 `numFreeRows_`（`RowContainer.cpp:483,365`）。

### 3.4 哪个内存池被计费

| 分配 | 池 | 锚点 |
|---|---|---|
| S1/S2/S3（operator 行存储）、S5 key 表、输出向量 | **operator 叶子池**：`memoryPool()` = `operator_->pool()` = `OperatorCtx::pool_` = `driverCtx_->addOperatorPool(...)`（node pool 下的 leaf child） | `StatefulOperator.h:137-139`、`Operator.h:390-392,62-64`、`Operator.cpp:30-39`、`Task.cpp:570-583` |
| S8/S9/S10/S11/S14/S15（`std::vector`/`std::string`/`make_shared`/`new`/F14） | **进程堆（malloc）**，不经任何 velox 池 | 这些容器均为标准库/folly 类型，代码中无 pool 参数 |
| 输入 Arrow 向量（Java 侧） | Arrow `RootAllocator(Long.MAX_VALUE)` | gluten `GlutenSessionResource.java:39` |
| 输入 Arrow 向量（velox 侧） | `importFromArrowAsOwner` **零拷贝**接管 Arrow 缓冲区，不复制 | velox4j `Arrow.cc:60-68`、velox `Bridge.h:153-161`；import 池为 session 的 "Arrow Import Memory Pool" 叶子池（`JniWrapper.cc:443-448`） |
| query 根池 | `MemoryManager::getVeloxPool(..., kAggregate)`，根池容量 `kMaxMemory`（= int64 max，**无上限**） | velox4j `StatefulQueryExecutor.cc:48-56`、`MemoryManager.cc:256-259`、velox `MemoryPool.h:43` |
| arbitrator | velox4j 自定义 `ListenableArbitrator`，容量增长时经 `AllocationListener::allocationChanged` 通知；rank 路径的 listener 是 `AllocationListener.NOOP` | velox4j `MemoryManager.cc:52-60,161-188`；gluten `GlutenSessionResource.java:37` |

### 3.5 有界性与溢出行为

- **有界的只有 LRU 缓存条目数**（`maxSize_`，3.1）。
- **无界的**：`RowContainer`（行数、string heap）、key 表（`HashTable` 随 key 数增长）、`StateTable`/`StateMap`（随 key 数增长，`doubleCapacity` 直到 `MAXIMUM_CAPACITY = 2^30`，`StateMap.h:118,559-568`；达到上限且 size > `MAX_ARRAY_SIZE` 才 `VELOX_FAIL`，`:570-583`）。
- **不能 spill**：`RowContainer` 本身没有 spill 路径（`RowContainer.h` 中 "spill" 仅出现在 accumulator 的 `extractForSpill`，`:42-69,403`）；rank 目录与 heap state 目录均无任何 spill 代码。
- **内存耗尽时**：velox 侧根池容量无限（3.4），`MemoryPoolImpl::grow` 对 `kMaxMemory` 容量的池直接 `VELOX_CHECK_NE(capacity_, kMaxMemory, "Can't grow with unlimited capacity")`（`MemoryPool.cpp:1111-1120`）——即 velox4j 配置下不会触发"超上限"错误，实际结果是 mmap 失败或 OOM kill。**未验证**：实际触发的是哪种失败（见第 8 节）。
- `RowContainer::kUnlimited`（`RowContainer.h:263`）在本用法中未被传入或使用。

---

## 4. 生命周期：一个输入批的时间线

### 4.1 从批到达到批边界（`AbstractTopNRanker::addInput`，`AbstractTopNRanker.cpp:279-333`）

| 步 | 动作 | 分配 | 释放 | 锚点 |
|---|---|---|---|---|
| 0 | Java `processElement`：`FlinkRowToVLVectorConvertor.fromRowData` 在 Arrow RootAllocator 上建 FieldVector，`fromArrowTable` 零拷贝导入为 velox `RowVector`；`inputQueue.put(rowVector)`；随后 `statefulRecord.close()` 只释放 Java 句柄 | Arrow 缓冲区（按行 1 个 vector） | Java 句柄立即释放；vector 由队列的 `shared_ptr` 持有直到被读走 | gluten `GlutenOneInputOperator.java:165-181`、`FlinkRowToVLVectorConvertor.java:48-67`；velox4j `BlockingQueue.cc:74-81`、`StaticJniWrapper.cc:96-106`、`CppObject.java:23-24` |
| 1 | `checkInputRowKinds`（appendOnly 或全 INSERT） | — | — | `:282-288` |
| 2 | `emissions_.clear()`（保留容量） | — | — | `:289` |
| 3 | `keySelector_->probe(inputVector)`：稳定哈希、`prepareForGroupProbe`、`groupProbe` 插入新 key 行、`registerNewRows` 置计数 0 并入 `dirtyRows_`、填 `rowToDistinct`；`keys_` 重建 | **新 key 行**（S13） | — | `:292-293`；`KeySelector.cpp:36-62`；`HeapStateKeySpace.h:323-380,547-554` |
| 4 | `decodeInputBatch`：每列一个 `DecodedVector`（resize 到列数，之后复用） | 首批分配，之后复用 | — | `:298`、`:377-387` |
| 5 | 逐行 `checkPartitionKeyNotNull` + `processRow(keys[i], i)` | 见 4.2 | — | `:304-307` |
| 6 | `buildEmitRowVector`：每列 `BaseVector::create(..., memoryPool())` + `extractColumn`（字符串 `memcpy` 到输出自己的 string buffer），rank 列 `AlignedBuffer::allocate<int64_t>`；`buildEmitRowKinds` `AlignedBuffer::allocate<int8_t>`；`pushOutput` | **输出向量**（operator 池） | 随下游消费/任务输出释放 | `:313-319`、`:461-517`；`RowContainer.cpp:835-851`、`FlatVector.cpp:104-120` |
| 7a | `container_->eraseRows(pendingErases_)`；`pendingErases_.clear()` | — | **退役行的变长数据进 string heap 空闲链表；行本体进容器空闲链表** | `:326-330`；`RowContainer.cpp:355-366,427-484` |
| 7b | `keyBytes_.clear()` | — | 每个不同 key 的序列化 key 字符串 | `:331` |
| 7c | `rankBackend_->reclaim()` → `HeapStateKeySpace::advance()`：`dirtyRows_` 排序去重，计数仍为 0 的行 `eraseKey` → `hashTable_->erase` → `rows_->eraseRows` | — | **死 key 行**（进 key 容器空闲链表） | `:332`；`HeapKeyedStateBackend.h:129-131`；`HeapStateKeySpace.h:511-521,537-540`；`HashTable.cpp:2097-2120,2164-2166` |

### 4.2 `processRow` 内部（以 Top-1 为例，`FastTop1Ranker.cpp:57-93`）

1. `CachePin pin(*this, key)`：
   - 构造：`keyBytes_ = ranker.keyBytesFor(key)`（**每个不同 key 每批一次序列化**，`AbstractTopNRanker.cpp:415-424`）；`cache_.get(keyBytes_)` 命中则 `numPins++`、移到 LRU 尾部（`SimpleLRUCache.h:337-355`）。
   - 未命中：`valueState_->value(key, ns_)` 读状态 → `make_unique<Top1Entry>` → `addPinned(keyBytes_, raw, 1)`：若 `curSize_ + 1 > maxSize_` 则 `free(spaceNeeded)` 从 LRU 头部淘汰未 pin 的条目（`SimpleLRUCache.h:313-316,368-381`）→ `freeEntry` 执行 `delete e->value; delete e`（`:384-395`）。**被淘汰条目指向的行不会被释放**：行属于 `container_`，状态条目仍引用它。
2. 比较与写入（2.1）。
3. `~CachePin` → `cache_.release(keyBytes_)`：`numPins--`，归零则 `pinnedSize_ -= size`（`SimpleLRUCache.h:358-365`）。

Top-N 的 `CachePin` 未命中额外做：`make_unique<Buffer>` + 从 list 逐个 `TopNBuffer::insert`（每个元素一次红黑树节点分配，可能触发 `addPinned` 淘汰另一个 key 的整个 tree）（`AppendOnlyTopNRanker.cpp:100-121`）。

### 4.3 缓存条目被淘汰时发生了什么

- Top-1：只删 `Top1Entry`（1 个指针）与 `Element`。状态条目与行不动；下次触达该 key 时 `CachePin` 未命中，从 `valueState_` 重放（`FastTop1Ranker.cpp:113-121`）。
- Top-N：只删 `Buffer`（multiset 析构释放树节点）与 `Element`；list 状态与行不动（`AppendOnlyTopNRanker.h:157-161`："its destructor frees tree nodes and never touches a state row"）。
- **没有任何行因缓存淘汰而被释放**；行只在 `pendingErases_` 路径上释放。

### 4.4 `close()` 的销毁顺序及原因

调用链：`StatefulTask::finish()` → `operatorChain_->close()`（`StatefulTask.cpp:279-290`）；若任务未经 `finish()` 死亡，`~StatefulTask()` 再 close 一次（`:56-74`）；`close()` 幂等。

派生类 `close()`（Top-1 `FastTop1Ranker.cpp:95-102`，Top-N `AppendOnlyTopNRanker.cpp:82-89`，FirstN `AppendOnlyFirstNRanker.cpp:102-108`）：

| 顺序 | 动作 | 为什么必须在前面 |
|---|---|---|
| 1 | `cache_.reset()` | 缓存值持有裸行指针；`SimpleLRUCache` 析构会 `free(maxSize_)` 删除每个 `Element` 的 value（`SimpleLRUCache.h:249-259`） |
| 2 | `valueState_.reset()` / `listState_.reset()` / `counterState_.reset()` | 句柄持有指向 storage 的 shared_ptr；释放后 storage/table/entry 链随之释放（registry 仍持一份，下一步清） |

基类 `close()`（`AbstractTopNRanker.cpp:335-358`）：

| 顺序 | 动作 | 为什么 |
|---|---|---|
| 3 | `keySerializer_.reset()` | 它持有指向 `HeapStateKeyOps` 的裸指针（`StateKeyHandle.h:179`） |
| 4 | `keySelector_.reset()` | 持有指向 key space 的裸指针 `keySpace_`（`KeySelector.h:148`）；其 `result_`/`keys_` 内的 `StateKeyHandle.handle` 指向 key 行 |
| 5 | `rankBackend_->close()`（若非空） | `onClose()`：`registry_.clear()`（释放 storage/table/entry；entry 的 `StateKeyHandle.handle` 此时仍有效）→ `keySpace_.reset()`（销毁 `HashTable`、key `RowContainer`、ops、serializer、`probeKeyLookup_`）→ `keySerializer_.reset()`（`HeapKeyedStateBackend.h:357-361`）。`KeyedStateBackend` 析构**不会**自动 close，所以必须显式调用（`AbstractTopNRanker.cpp:347-354` 注释） |
| 6 | `rankBackend_.reset()` | — |
| 7 | `container_.reset()` | **最后**释放行存储：此时已无任何指向行的裸指针 |
| 8 | `StatefulOperator::close()` | 基类：`keyedBackend_`（此处为空）、targets、wrapped `EmptyOperator`、`combinedWatermarkStatus_`（`StatefulOperator.cpp:149-169`） |

- 成员声明顺序保证"未调用 `close()` 就析构"时仍然安全：`container_` 声明在 `decodedInput_`、`rankBackend_`、`keySelector_`、`pendingErases_`、`keySerializer_`、`keyBytes_`、`emissions_` **之前**（`AbstractTopNRanker.h:258-310`），C++ 成员逆序析构 → `container_` 最后销毁（`AbstractTopNRanker.h:258-263,270-277` 注释）。派生类成员（`cache_`、`valueState_`/`listState_`）声明在基类之后，先于基类析构。
- `HeapStateKeySpace` 内部顺序：`hashTable_` 在 `probeKeyLookup_` 之前声明，析构逆序即 lookup 先死（`HeapStateKeySpace.h:601-616`）。
- `pendingErases_` 与 `emissions_` 在 `close()` 时**不清空**——它们是 `vector<char*>`/`vector<EmitRow>`，析构时不解引用，安全。

---

## 5. 当前设计"不持有"的东西与由此带来的风险

### 5.1 不在内存里的东西

| 不存在的东西 | 依据 | 效果 |
|---|---|---|
| checkpoint 缓冲 / 序列化副本 | rank 状态不进 checkpoint 走查（S4 说明）；`RowPtrSerializer::serialize/deserialize` 一律 `VELOX_FAIL`（`AbstractTopNRanker.h:167-184`）；`beginRestore/completeRestore` 只是推进相位（`AbstractTopNRanker.cpp:263-277`） | 没有序列化开销，也没有快照期间的 copy-on-write 副本 |
| 行的序列化拷贝（Flink 的 `inputRowSer.copy`） | 行只以 `char*` 存在一份（`AppendOnlyTopNRanker.h:49-52`） | 状态、缓存、输出三者零拷贝共享 |
| Java 侧的行缓存 | Java 只持有 Arrow 输入向量（按 `processElement` 一行一向量，用完即关句柄）与输出 `RowData` 列表（`GlutenOneInputOperator.java:165-181,212-241`） | Java 堆不随 key 数增长 |
| Arrow 侧的 managed memory 设置 | `RootAllocator(Long.MAX_VALUE)`，无上限（`GlutenSessionResource.java:39`） | Arrow 分配不计入 Flink managed memory |

### 5.2 风险

1. **随 key 数无界增长**：每个见过的 key 至少在 key 表留一行（S13，仅当该 key 的所有状态条目都被删除后才回收——三个 ranker 都**从不删除**状态条目：Top-1 只 update、Top-N 只 add/rewrite、FirstN 只 update），加 Top-1/Top-N 各 rankEnd 个容器行 + 每 key 的 `StateMapEntry` + 装箱 `shared_ptr`。缓存容量只限制"缓存的 key 数"，**不限制驻留的 key 数**。
2. **重启丢状态**：`RowPtrSerializer` 不可序列化，rank 状态不在快照内 → 作业失败重启后 Top-N/Top-1/FirstN 全部从空开始（FirstN 的计数器虽用 `SharedPtrSerializer` 可序列化，但同样不在走查内，`AppendOnlyFirstNRanker.cpp:48-50`）。
3. **内存池不计费**：状态表、条目、装箱指针、LRU 都在 malloc 堆，velox 的内存统计与仲裁（`ListenableArbitrator`、`reclaimableBytes`）看不到它们；只有 `RowContainer` 与输出向量计入 operator 池。
4. **高水位不回落**：`eraseRows` 只把行放入空闲链表（3.3），所以 Top-N 在大量 churn 后容器预留量停留在峰值；key 表的 `HashTable` 也没有 shrink（**未验证** shrink 行为，见第 8 节）。
5. **输入批次大小 = 1 行**：Java 侧每个 `StreamRecord` 单独 `put` 一个 1 行 Arrow 向量（`FlinkRowToVLVectorConvertor.java:60-66` 的 `allocateNew(1)`），每次 `addInput` 都要走完整的 7 步（含 `reclaim()` 对 `dirtyRows_` 排序）——不是内存风险，但是每批固定开销。

---

## 6. Java 侧内存画像（gluten `rank-firstn` + velox4j `rank-firstn`）

| 结构 | 类型 | 拥有者 | 创建 | 销毁 | 内容/大小 |
|---|---|---|---|---|---|
| `GlutenSessionResource` | 每 operator 一个 | `GlutenOneInputOperator.sessionResource_` | `initSession()`，`GlutenOneInputOperator.java:123` | `close()`，`:299-303`；`GlutenSessionResource.java:42-55` | `MemoryManager`（velox 根池 + Arrow allocator + arbitrator）、`Session`、Arrow `RootAllocator(Long.MAX_VALUE)` |
| 输入桥 | `RowDataInputBridge` | `inputBridge_` | 构造函数，`:92` | 随 operator | 无状态 |
| 输出桥 | `RowDataOutputBridge`（复用 1 个 `StreamRecord` 对象） | `outputBridge_` | `:93` | 随 operator | 1 个 `StreamRecord` |
| 输入阻塞队列 | velox4j `BlockingQueue`（`std::queue<RowVectorPtr>` + `ContinuePromise` + mutex） | `inputQueue_`（Java 句柄 → C++ 对象） | `initSession()` 的 `newBlockingQueue()`，`:125` | `close()`：`noMoreInput()` 再 `close()`，`:286-295`；`BlockingQueue.cc:112-124` | **无容量上限**（`put` 不检查长度，`BlockingQueue.cc:74-81`）；每个元素是一个零拷贝接管 Arrow 缓冲区的 `RowVector` |
| 输入 Arrow 向量 | `FieldVector` × (列数 + 1 个 `$row_kind` TinyIntVector) | Java 本地变量 → Arrow 缓冲区由 velox `RowVector` 接管 | `processElement`，`:169-173` | 队列 `read()` 弹出后、velox 处理完该批时随 `RowVector` 引用归零释放 release 回调 | 1 行；分配自 RootAllocator |
| `StatefulRecord`（Java 包装） | `StatefulRecord` | 本地变量 | `:169-171` | `:176-178` 立即 `close()`（仅释放对象仓库句柄） | 不拥有缓冲区 |
| 输出 `RowData` 列表 | `List<GenericRowData>` | `drainTaskOutput` 本地 | `outputBridge.collect`，`:231-232`；`VectorOutputBridge.java:99-101` | 发往下游后随 Flink 网络缓冲序列化释放 | 每输出行一个 `GenericRowData` + 每字段一个装箱对象 |
| 输出 Arrow StructVector | `Arrow.toArrowVector(allocator, loadedVector)` | 本地 | `VectorOutputBridge.java:78` | `finally` 中 `close()`，`:100-101` | 临时，RootAllocator 分配后立即释放 |
| Flink 侧 keyed state backend | `getKeyedStateBackend()` 仅用于判断是否 RocksDB | — | — | — | rank 路径下 Flink 的 backend **不存储任何 rank 状态**：`initializeNativeState` 对非 RocksDB 调 `task.initializeState(0, null)`（`:348-355`）→ JSON `"{}"`（velox4j `SerialTask.java:114-116`）→ `params == nullptr` → 默认 `HashMapStateBackend`，`maxParallelism=128, startKeyGroup=0, numKeyGroups=128`（velox `StatefulTask.cpp:90-96`、`StateBackend.h:67,75-76`） |

- **Java 堆上没有按 key 的对象**：所有按 key 的状态都在 native 侧（malloc 堆 + operator 池）。
- **managed memory**：代码中未见 rank 路径申请 Flink managed memory（gluten `GlutenOneInputOperator.java` 无 `getContainingTask().getManagedMemoryStore` 之类调用）。
- **快照**：`snapshotNativeState` 调 `task.snapshotState(checkpointId)`（`:338-340`），native 侧返回的字符串列表对 rank 算子为空（因为 rank backend 不在走查内，5.1）。

---

## 7. 原生 Flink 1.19 对比（`HashMapStateBackend` vs RocksDB）

### 7.1 `HashMapStateBackend`（堆对象）——每 key 的 Java 对象

共同层（所有 keyed state）：
- **key 对象**：`BinaryRowDataKeySelector.getKey` 返回 `projection.apply(value).copy()`——**每条输入记录一份 key 的拷贝**（`flink-table/.../keyselector/BinaryRowDataKeySelector.java:43-50`）；`setCurrentKey` 直接把它设为 current key（`AbstractKeyedStateBackend.java:246-251`）。
- **状态表条目** `CopyOnWriteStateMap.StateMapEntry`：`key`（引用）、`namespace`（引用）、`state`、`next`、`entryVersion`、`stateVersion`、`hash`（`CopyOnWriteStateMap.java:815-848`）；每 key group 一张 `CopyOnWriteStateMap`，桶数组 `StateMapEntry[]`（`StateTable.java:77,98-100`）。

| 函数 | 每 key 的状态条目 `state` 指向 | 每 key 的缓存对象 |
|---|---|---|
| `FastTop1Function` | `HeapValueState` 的 `stateTable.put(currentNamespace, value)`，value = `inputRowSer.copy(input)` 一份 **RowData 深拷贝**（`FastTop1Function.java:134-135,148-149`） | Guava `Cache<RowData, RowData> kvCache`：每 entry 一个 `ReferenceEntry`（key = currentKey 引用，value = 同一个拷贝）；**write-behind**：只有 `snapshotState`（`:162-168`）或 SIZE 淘汰（`:175-195`）时才写 `dataState` |
| `AppendOnlyTopNFunction` | `HeapMapState`，`Map<UK, UV>` = `HashMap<RowData sortKey, List<RowData>>`；每个不同 sort key 一个 `HashMap` 条目 + 一个 `ArrayList<RowData>`，每行一份 `inputRowSer.copy` 拷贝；`put(sortKey, new ArrayList<>(inputs))` 每次写入**再拷贝一份 ArrayList**（浅拷贝，`AppendOnlyTopNFunction.java:132-138`） | Guava `Cache<RowData, TopNBuffer> kvSortedMap`；`TopNBuffer` = `TreeMap<RowData, Collection<RowData>>`，每个不同 sort key 一个 `TreeMap.Entry` + 一个 `ArrayList`（`TopNBuffer.java:43,59-69`）；**buffer 与 dataState 共享同一批 RowData 拷贝对象**（`buffer.put(sortKey, copy)` 后 `dataState.put(sortKey, new ArrayList<>(inputs))`，浅拷贝列表） |
| `AppendOnlyFirstNFunction` | `HeapValueState<Integer>`：一个 `Integer` 装箱对象（`state.update(currentRank)`，`AppendOnlyFirstNFunction.java:89-90`） | 无缓存 |

要点：
- Top-N 在 heap backend 下**每行一份 RowData 拷贝**，但 tree 与 state 共享这份拷贝；此外每次写入多一个 `ArrayList` 外壳。
- Guava cache 的 `maximumSize(lruCacheSize)` 同样以 **key 个数**为单位（`FastTop1Function.java:104`、`AppendOnlyTopNFunction.java:98`）。
- Top-1 的 write-behind 意味着：未淘汰、未快照的最新 Top-1 行**只存在于 Guava cache**（state 里可能是旧值）——GFV 版改为 write-through（`FastTop1Ranker.h:45-49`）。

### 7.2 `EmbeddedRocksDBStateBackend`（序列化字节）——每 key 的内容

| 函数 | RocksDB 中的键 | RocksDB 中的值 | Java 堆上长期存在的对象 |
|---|---|---|---|
| `FastTop1Function` | `key-group | namespace | key` 复合字节（`AbstractRocksDBState.java:162-165`） | 序列化的 RowData（`serializeValue`，`:167-169`） | 无每 key 对象；只有 `ColumnFamilyHandle`、`WriteOptions`、`DataOutputSerializer(128)`/`DataInputDeserializer`、`SerializedCompositeKeyBuilder`（`:68-74`） |
| `AppendOnlyTopNFunction` | 复合键 + user key（sort key 序列化，`AbstractRocksDBState.java:150-154`；`RocksDBMapState.java:133-139`）——**每个不同 sort key 一条记录** | 序列化的 `List<RowData>` | 同上 |
| `AppendOnlyFirstNFunction` | 复合键 | 序列化的 `Integer` | 同上 |

- 读写都是 `backend.db.get/put(columnFamily, writeOptions, keyBytes, valueBytes)`（`RocksDBValueState.java:79-104`、`RocksDBMapState.java:133-139`）：每次访问重新序列化 key，值反序列化为临时 RowData。
- Guava cache 在 RocksDB backend 下仍然存在于 Java 堆（函数代码不区分 backend），缓存未命中时从 RocksDB 反序列化重建 `TopNBuffer`（`AppendOnlyTopNFunction.java:153-166`）。

### 7.3 GFV 与两者的差异一句话

GFV rank 的状态既不是 Java 堆对象也不是序列化字节，而是 **native 侧 `RowContainer` 的行 + 指向它的装箱 `shared_ptr`**：行本体计入 velox operator 池，索引/条目/缓存在 malloc 堆；没有 checkpoint 面。

---

## 8. 未核实项

1. **内存耗尽时的实际失败形态**：velox 根池容量为 `kMaxMemory`，`MemoryPoolImpl::grow` 对无限容量池直接 CHECK 失败（`MemoryPool.cpp:1111-1120`），但 `ListenableArbitrator::growCapacity` 是否会在之前介入、最终抛出 `std::bad_alloc` 还是 mmap 错误——未追踪到底。
2. **`HashTable` 的 shrink 行为**：只确认 `erase` 存在（`HashTable.cpp:2097-2120`），未核实 key 表桶数组在 key 数下降后是否收缩（推断不收缩，未读 `rehash` 收缩路径）。
3. **`HeapStateKeySpace::advance` 中 `dirtyRows_` 的排序成本**：确认是 `std::sort` + `unique`（`HeapStateKeySpace.h:512-514`），未测量大批量新 key 时的开销。
4. **`HashStringAllocator` 对"非直接从 pool 分配"的大块是否最终归还 pool**：只读到 `free()` 进入 `freeLists_`（`HashStringAllocator.cpp:455-487`）与 `freeToPool`（`:155-166`）两条路径，未追踪 arena 整体空闲时是否归还。
5. **Flink `HashMapStateBackend` 下 `kvCache` Guava entry 的精确字段布局**：引用的是 Guava 31 的 `ReferenceEntry`，未读 Guava 源码核对字段。
6. **Flink `HeapMapState` 的 `Map<UK,UV>` value 是否在 `put` 时整体拷贝**：读到 `stateTable.put(currentNamespace, userMap)`（`HeapMapState.java:98-105`），未核对 `CopyOnWriteStateMap.get` 返回的对象是否为快照下的 copy-on-write 副本（注释表明同步快照下不拷贝，`CopyOnWriteStateMap.java` 类注释）。
7. **gluten 侧是否对 rank 配置了 managed memory 权重**：只 grep 了 `GlutenOneInputOperator.java`，未全局搜索 `setManagedMemoryWeight`/`RESOURCE_MANAGER`。
8. **Arrow `RootAllocator` 的实际内存占用是否被 Flink 统计**：未见相关代码；未核实 gluten 其他模块是否有 listener。
9. **`RowContainer` 对 complex 类型（ARRAY/MAP/ROW）列的存储**：只核实了 VARCHAR/VARBINARY 路径；`storeComplexType` 存在（`RowContainer.cpp:853`）但未读其分配细节。
10. **`StateMap` 的增量 rehash 触发阈值**：`threshold_ = 3/4 capacity`（`StateMap.h:573`）已核实，但与 rank 场景的相关性未评估。

---

## 附：锚点索引（按文件）

| 文件 | 关键行 |
|---|---|
| `velox/experimental/stateful/rank/AbstractTopNRanker.h` | 91-93 无 checkpoint；125-130 backend 不在走查；167-184 `RowPtrSerializer` fail-loud；188-192 `EmitRow`；244-249 `lruCapacity_`；258-310 成员声明顺序 |
| `.../AbstractTopNRanker.cpp` | 170-175 容量公式；224-233 `initialize`；235-261 `initializeStateBackend`；279-333 `addInput`；335-358 `close`；377-387 decode；403-413 `storeRow`；415-424 `keyBytesFor`；461-517 输出物化 |
| `.../FastTop1Ranker.h` | 41-49 write-through；76-83 `Top1Entry`；97-114 `CachePin`；122-127 成员 |
| `.../FastTop1Ranker.cpp` | 40-55 `registerState`；57-93 `processRow`；95-102 `close`；104-137 `CachePin` |
| `.../AppendOnlyTopNRanker.h` | 49-56 零拷贝共享；78-84 类型别名；93-110 `CachePin`；151-161 成员 |
| `.../AppendOnlyTopNRanker.cpp` | 54-67 `registerState`；82-89 `close`；91-125 `CachePin`；127-176 带行号；178-207 无行号；209-223 `checkRange`；225-246 truncate/rewrite |
| `.../AppendOnlyFirstNRanker.h` | 44-48 无缓存；78-83 counterState |
| `.../AppendOnlyFirstNRanker.cpp` | 42-60 `registerState`；62-100 `processRow`；102-108 `close` |
| `.../TopNBuffer.h` | 40-86；75-83 multiset 与 upper_bound 插入 |
| `velox/common/caching/SimpleLRUCache.h` | 126-156 add/addPinned 契约；147-150 每 entry 大小估算；204-237 Element 与成员；249-259 析构；300-334 addInternal；337-365 get/release；368-395 free/freeEntry |
| `velox/experimental/stateful/StatefulOperator.h/.cpp` | h:137-139 memoryPool；h:194-204 keyedBackend_ 析构说明；cpp:149-169 close；348-393 snapshot/restore 走查 |
| `velox/experimental/stateful/StatefulTask.cpp` | 56-74 析构 close；81-102 `initStateBackend`；239-257 `initializeState`；279-293 `finish` |
| `velox/experimental/stateful/KeySelector.h/.cpp` | h:145-157 成员；cpp:36-67 probe/keys |
| `velox/experimental/stateful/state/heap/HeapKeyedStateBackend.h` | 73-94 构造；129-131 reclaim；219-252 storage 工厂；290-322 onSnapshot；357-361 onClose；494-504 成员顺序 |
| `.../HeapStateKeySpace.h` | 240-320 构造；323-380 probe；485-521 生命周期回调与 advance；537-563 eraseKey/registerNewRows/refCount；601-643 成员与 scratch |
| `.../HeapStateStorage.h` | 45-129 value storage；135-246 list storage（231-240 getOrCreate） |
| `.../StateTable.h` | 37-52；103-122 |
| `.../StateMap.h` | 53-102 entry；116-120 常量；123-148 构造；157-183 get；379-408 putEntry；442-465 addNew；559-587 doubleCapacity/makeTable |
| `velox/experimental/stateful/state/StateKeyHandle.h` | 54-107 handle；156-181 serializer |
| `velox/experimental/stateful/TypeSerializer.h` | 77-115 erase/view/restore；374-407 SharedPtrSerializer |
| `velox/experimental/stateful/state/TypedState.h` | 123-167 TypedValueState；173-217 TypedListState |
| `velox/experimental/stateful/state/StateBackend.h` | 63-76 默认参数；171-187 createKeyedStateBackend |
| `velox/exec/RowContainer.h` | 261-287 构造；320-348 newRow/eraseRows；778-800 字节统计；909,1016-1018 空闲链表；1445-1483 free*；1502-1570 成员 |
| `velox/exec/RowContainer.cpp` | 133-285 布局计算；287-308 析构/newRow；355-366 eraseRows；427-484 free*；568-600 store；835-851 extractString；1017-1040 clear；1086-1110 estimate/sizeIncrement |
| `velox/common/memory/AllocationPool.h/.cpp` | h:29 kMinPages；h:112-113 阈值/上限；cpp:51-77 allocateFixed；92-135 newRunImpl |
| `velox/common/memory/HashStringAllocator.h/.cpp` | h:46-51 kMinAlloc/kMaxAlloc；h:189-195 copyMultipart；h:294-312 retainedSize/freeSpace；h:350-353 常量；cpp:155-166 freeToPool；442-487 free；566-588 storeStringFast；621-639 copyMultipartNoInline |
| `velox/type/StringView.h` | 51,110-111 kInlineSize |
| `velox/exec/HashTable.h/.cpp` | h:478-486,562-566 构造/allocatedBytes；cpp:47-80 构造；2097-2120,2164-2166 erase |
| `velox/common/memory/MemoryPool.cpp` | 1111-1128 grow 的无限容量 CHECK |
| velox4j `StatefulQueryExecutor.cc` | 34-56 queryCtx 与根池；158-177 initializeState |
| velox4j `MemoryManager.cc` | 52-60 默认容量配置；161-188 growCapacityInternal；254-257 根池 kMaxMemory |
| velox4j `BlockingQueue.h/.cc` | h:57-61 成员；cc:49-81 read/put；112-124 close |
| velox4j `Arrow.cc` | 51-66 import/export |
| velox `vector/arrow/Bridge.h` | 153-161 importFromArrowAsOwner 语义 |
| gluten `GlutenOneInputOperator.java` | 63-72 成员；113-152 initSession；164-181 processElement；212-241 drain；272-305 close；332-355 snapshot/initialize |
| gluten `GlutenSessionResource.java` | 36-40 构造（RootAllocator）；42-55 close |
| gluten `FlinkRowToVLVectorConvertor.java` | 48-67 fromRowData；69-107 toRowData |
| gluten `StreamExecRank.java` | 411 cacheSize；450-462 StreamTopNNode |
| Flink `FastTop1Function.java` | 60-67 字段；93-118 open；120-160 processElement；162-168 snapshotState；175-195 removal listener |
| Flink `AppendOnlyTopNFunction.java` | 60-69 字段；95-120 open；122-147 processElement；149-170 initHeapStates；172-215 with row number；217-247 without |
| Flink `AppendOnlyFirstNFunction.java` | 43-44 字段；66-75 open；77-97 processElement |
| Flink `TopNBuffer.java` | 40-50 字段；59-69 put；78-85 putAll |
| Flink `AbstractTopNFunction.java` | 62 DEFAULT_TOPN_SIZE；189-191 getDefaultTopNSize；248-319 collect* 与 createOutputRow |
| Flink `CopyOnWriteStateMap.java` | 815-875 StateMapEntry；314-336 put/putAndGetOld |
| Flink `HeapValueState.java` | 70-90 value/update |
| Flink `HeapMapState.java` | 83-105 get/put |
| Flink `StateTable.java` | 77 keyGroupedStateMaps；98-100 创建；143-167 get/put |
| Flink `AbstractKeyedStateBackend.java` | 246-251 setCurrentKey |
| Flink `BinaryRowDataKeySelector.java` | 42-50 getKey 带 copy |
| Flink `RocksDBValueState.java` | 79-104 value/update |
| Flink `AbstractRocksDBState.java` | 68-74 成员；150-180 序列化键值 |
| Flink `RocksDBMapState.java` | 133-139 put |
| Flink `ExecutionConfigOptions.java` | 501-504 默认 10000 |
