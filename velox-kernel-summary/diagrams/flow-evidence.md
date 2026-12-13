# 流程图步骤的原文依据

每章页面“关键流程”一节的流程图取自该章的第一个流程。下表列出每一步对应的原文依据，来源是章节文档（`/root/gfv/skills/velox-kernel-knowledge-base/references/`）。

## 第 1 章：一次 VELOX_USER_CHECK 失败后的异常传播与转换

原文小节：`1.5.1`

检查宏展开组装参数 | `VELOX_USER_CHECK(expr, ...)` 展开为 `_VELOX_USER_CHECK_IMPL(expr, #expr, ...)`（`common/base/Exceptions.h:374-375`）；`_VELOX_USER_CHECK_IMPL` 固定异常类型 `VeloxUserError`、来源 `USER`、错误码 `INVALID_ARGUMENT`、不可重试（`common/base/Exceptions.h:255-263`）；`_VELOX_CHECK_AND_THROW_IMPL` 在表达式为假时调用 `_VELOX_THROW_IMPL`（`common/base/Exceptions.h:176-188`）；`_VELOX_THROW_IMPL` 生成静态 `VeloxCheckFailArgs{...}`，格式化消息，再调用 `veloxCheckFail`（`common/base/Exceptions.h:156-174`）
计数并抛出用户错误 | `veloxCheckFail` 对 `VeloxUserError` 不打 `LOG(ERROR)`（系统错误才打），然后 `++threadNumVeloxThrow()` 并 `throw`（`common/base/Exceptions.h:60-83`）
构造时采集栈与上下文 | `VeloxUserError` 构造把来源强制为 `USER`、类型为 `kUser`，再委托 `VeloxException`（`common/base/VeloxException.h:293-303`）；`VeloxException` 构造经 `State::make` 采集栈（受开关控制），并填充线程局部上下文（`common/base/VeloxException.cpp:78-103`、`common/base/VeloxException.cpp:174-185`）
Driver 原样重抛异常 | 传播到 Driver：`CALL_OPERATOR` 宏对 `VeloxException` 原样重抛，对其他 `std::exception` 用 `VELOX_FAIL` 包装成运行时错误（`exec/Driver.cpp:363-383`）
记录静默抛出计数 | Driver 在算子调用结束后把 `threadNumVeloxThrow()` 记为 `numSilentThrow` 运行时统计（被上层捕获的“静默抛出”计数）（`exec/Driver.cpp:42-48`、`exec/Driver.cpp:373`）
Task 记录首个错误 | 终止任务：`Task::setError(exception_ptr)` 只记录第一个错误，然后 `terminate(kFailed)` 并回调 `onError_`（`exec/Task.cpp:2978-2994`）
取 what() 生成错误消息 | 转成错误消息：`errorMessageImpl` 重抛 `exception_ptr` 并取 `e.what()`；非 `std::exception` 类型得到 `<Unknown exception type>`（`exec/Task.cpp:92-105`）
JNI 出口转 Java 异常 | GFV 出口：velox4j 的 `JNI_METHOD_END` 捕获 `std::exception` 并 `env->ThrowNew(VeloxException 类, e.what())`，未类型异常固定文本 `Unknown native exception`（`velox4j:src/main/cpp/main/velox4j/jni/JniCommon.h:32-45`）

## 第 2 章：类型构造

原文小节：`2.5.1`

标量访问函数返回静态单例 | `INTEGER()` 等访问函数由宏生成，返回 `ScalarType<KIND>::create()` 的静态单例（`type/Type.cpp:905-920`、`type/Type.h:732-736`）
DECIMAL 按精度选类型 | `DECIMAL(p, s)` 按精度选择 `ShortDecimalType` 或 `LongDecimalType`，构造函数内校验参数（`type/Type.cpp:928-933`、`type/Type.h:788-804`）
复合类型各自新建实例 | `ARRAY(elem)`、`MAP(k, v)`、`ROW(names, types)`、`FUNCTION(args, ret)` 各自新建 `shared_ptr` 实例（`type/Type.h:1480-1495`、`type/Type.cpp:865-903`）
按 kind 经分派宏构造 | `createScalarType(kind)` 经标量分派宏；`createType(kind, children)` 对 FUNCTION/UNKNOWN 特判后经 `VELOX_DYNAMIC_TYPE_DISPATCH`（`type/Type.cpp:935-956`）
模板构造入口的限制 | `createType<KIND>` 模板：原始类型不允许有子类型并返回标量单例；ROW 与 OPAQUE 的特化直接报 "Not supported"（`type/Type.h:1893-1903`、`type/Type.cpp:958-962`、`type/Type.cpp:976-980`）
模板后端转发类型工厂 | `Type::create<KIND>(children…)` 与 `CppToType<T>::create()` 都转发到 `TypeFactory<KIND>::create()`（`type/Type.h:543-547`、`type/CppToType.h:26-31`）

## 第 3 章：BaseVector::create 按 type 创建向量

原文小节：`3.5.1`

转入私有 createInternal | 调用方 `BaseVector::create<T>(type, size, pool)` 转入私有 `createInternal`，结果 `static_pointer_cast<T>`（`vector/BaseVector.h:741`）
断言 type 非空并取 kind | `createInternal` 先断言 `type` 非空，再取 `type->kind()` 作为分派键（`vector/BaseVector.cpp:306`）
复合类型递归创建子向量 | `kind == ROW`：对每个字段递归 `create(childAt(i), size, pool)`，再构造无 nulls 的 `RowVector`（`vector/BaseVector.cpp:313`）；`kind == ARRAY`：分配 offsets/sizes，递归创建长度为 0 的 elements 向量（`vector/BaseVector.cpp:320`）；`kind == MAP`：分配 offsets/sizes，递归创建长度为 0 的 keys 与 values 向量（`vector/BaseVector.cpp:334`）
UNKNOWN 建全 null 向量 | `kind == UNKNOWN`：分配全 null 的 nulls，构造 `values == nullptr` 的 `FlatVector<UnknownValue>`（`vector/BaseVector.cpp:351`）
其余 kind 走标量分派宏 | 其余 kind：`VELOX_DYNAMIC_SCALAR_TYPE_DISPATCH_ALL(createEmpty, kind, size, pool, type)`（`vector/BaseVector.cpp:361`）
createEmpty 返回 FlatVector | `createEmpty<kind>`：`T = TypeTraits<kind>::NativeType`；`StringView` 类型分配时初始化为空串，其余不初始化；返回 `FlatVector<T>`（`vector/BaseVector.cpp:277`）
常量走 createConstant 旁路 | 常量旁路：`createConstant(type, variant, size, pool)` 对原始类型直接 new `ConstantVector<T>`，复合类型先 `variant` 向量化再 `wrapInConstant`（`vector/BaseVector.cpp:895`）

## 第 4 章：流程 A：Substrait Plan → Velox PlanNode

原文小节：`4.5`

# ch04 流程图步骤依据

- 流程：流程 A：Substrait Plan → Velox PlanNode（原文 4.5 节流程 A，入口锚点 `substrait/SubstraitToVeloxPlan.cpp:555`）

步骤 | 原文依据（锚点或原句）
--- | ---
调用 toVeloxPlan | 调用方先把字节反序列化为 `::substrait::Plan`（protobuf），再调用 `toVeloxPlan(plan)`；`substrait/SubstraitToVeloxPlan.h:85`
校验类型扩展 | checkTypeExtension：扩展中若含非 "UNKNOWN" 的类型扩展则失败；`substrait/SubstraitToVeloxPlan.cpp:769`
构造函数映射 | constructFunctionMap：遍历 extensions 的 extension_function，建立 function_anchor→name 映射；`substrait/SubstraitToVeloxPlan.cpp:755`
创建表达式转换器 | 创建 SubstraitVeloxExprConverter(pool_, functionMap_)；`substrait/SubstraitToVeloxPlan.cpp:564`
转换根 Rel | 要求 `relations_size()==1`，有 root 则转 RelRoot，否则转 Rel；`substrait/SubstraitToVeloxPlan.cpp:568`
按类型分派 Rel | `toVeloxPlan(const Rel&)` 按 has_aggregate/project/filter/read/fetch/sort 逐一分派，Read 另建 SplitInfo 记入 splitInfoMap_；`substrait/SubstraitToVeloxPlan.cpp:518`
递归转换子输入 | 子输入统一经 `convertSingleInput(rel)` 递归；`substrait/SubstraitToVeloxPlan.h:176`
生成 ITypedExpr | 表达式经 `exprConverter_->toVeloxExpr(expr, inputType)`，按 Literal/ScalarFunction/Selection/Cast/IfThen 生成对应 ITypedExpr；`substrait/SubstraitToVeloxExpr.cpp:335`

## 第 5 章：编译流程（ExprSet 构造 → compileExpressions）

原文小节：`5.5.1`

构造 ExprSet 触发编译 | `ExprSet` 构造调用 `compileExpressions(sources, execCtx, this, enableConstantFolding)`，再合并各表达式的字段集合（`expression/Expr.cpp:1759-1770`）
创建作用域应用重写 | 创建顶层 `Scope`，先收集支持扁平化的函数名集合，只对注册表加一次读锁（`expression/ExprCompiler.cpp:594-600`）；每个表达式先经 `rewriteExpression` 应用已注册重写，首个返回非空的重写生效（`expression/ExprCompiler.cpp:360-367`、`expression/ExprCompiler.cpp:538-541`）
复用已编译子表达式 | 若 `ITypedExpr` 已在当前作用域编译过，则复用并标记 `setMultiplyReferenced`、加入 `toReset_`，重新计算元数据（`expression/ExprCompiler.cpp:376-387`）
递归编译并展平输入 | `compileInputs` 递归编译输入；对 `and`/`or` 及支持扁平化的同名调用，把嵌套调用展平为一个参数列表（`expression/ExprCompiler.cpp:173-212`、`expression/ExprCompiler.cpp:109-122`）
转换行构造与 cast 节点 | `ConcatTypedExpr` 编译为 `row_constructor` 特殊形式（`expression/ExprCompiler.cpp:397-403`）；`CastTypedExpr` 源类型与目标类型相同时直接返回输入，否则按 `nullOnFailure` 选择 `try_cast` 或 `cast`（`expression/ExprCompiler.cpp:404-415`）
三级顺序解析函数调用 | `CallTypedExpr` 按特殊形式注册表 → 向量函数表 → 简单函数表的顺序解析（`expression/ExprCompiler.cpp:416-453`）；三者均未命中时报"函数名未注册"或"参数类型未注册"（`expression/ExprCompiler.cpp:471-483`）
转换字段引用常量与 lambda | `FieldAccessTypedExpr` → `FieldReference(字段名)`（`expression/ExprCompiler.cpp:485-495`）；`DereferenceTypedExpr` → `FieldReference(下标)`，`ConstantTypedExpr` → `ConstantExpr`，`InputTypedExpr` 直接 `VELOX_UNSUPPORTED`（`expression/ExprCompiler.cpp:496-507`）；`LambdaTypedExpr` 新建作用域编译函数体，把未在局部定义的引用转成捕获字段，产出 `LambdaExpr`（`expression/ExprCompiler.cpp:257-300`）
计算元数据并常量折叠 | 编译后调用 `computeMetadata` 计算确定性、字段集合、空值传播等（`expression/ExprCompiler.cpp:521`）；`enableConstantFolding` 且不是字面量时，`tryFoldIfConstant` 用单行空 `RowVector` 试算，成功则替换为 `ConstantExpr`，抛 `VeloxUserError` 则保留原表达式（`expression/ExprCompiler.cpp:302-342`、`expression/ExprCompiler.cpp:524-526`）

## 第 6 章：一次函数调用：从按名解析到绑定具体函数

原文小节：`6.5.1`

步骤 | 原文依据（锚点或原句）
--- | ---
计划侧带入函数名与返回类型 | 计划侧带入名字与返回类型：gluten 把 Flink 算子名换成 velox 函数名并生成 `CallTypedExpr(resultType, params, functionName)`：`gluten:gluten-flink/planner/src/main/java/org/apache/gluten/rexnode/functions/BaseRexCallConverters.java:90`
编译器查特殊形式表 | 表达式编译遇到 `CallTypedExpr`：`ExprCompiler` 先查特殊形式表：`expression/ExprCompiler.cpp:417`
查向量函数表逐签名绑定 | 再查向量函数表：`getVectorFunctionWithMetadata(name, inputTypes, constantInputs, config)`：`expression/ExprCompiler.cpp:421`；向量路径逐签名 `SignatureBinder::tryBind`，第一个成功者调用工厂并返回元数据：`expression/VectorFunction.cpp:140`
失败后转查简单函数表 | 向量路径失败再查简单函数表：`simpleFunctions().resolveFunction(name, inputTypes)`：`expression/ExprCompiler.cpp:434`
按物理类型与优先级选实现 | 简单路径逐候选签名 `tryBind`，再按物理类型匹配（UNKNOWN 视为通配）与最低优先级选实现：`expression/SimpleFunctionRegistry.cpp:160`
校验计划返回类型 | 简单路径校验计划返回类型与解析结果等价，否则 `VELOX_USER_CHECK` 失败：`expression/ExprCompiler.cpp:436`
经工厂创建适配器包装为节点 | 简单路径经工厂创建 `SimpleFunctionAdapter`，与向量路径一样包装为 `Expr` 节点：`expression/ExprCompiler.cpp:445`
两路失败汇总签名报错 | 两路都失败：汇总向量与简单两张表的全部签名后报错：`expression/ExprCompiler.cpp:455`

## 第 7 章：A. Task 生命周期（并行模式）

原文小节：`7.5`

构造 Task 并挂入任务表 | `Task::create()` 构造 Task、建任务根池并挂入进程任务表：`exec/Task.cpp:276-287`
添加 split 与 noMoreSplits | 调用方添加 split 并在结束时发 noMoreSplits：`exec/Task.h:247-272`
start 规划各条 pipeline | `Task::start(maxDrivers)` 依次执行 createDriverFactoriesLocked、initializePartitionOutput、createAndStartDrivers：`exec/Task.cpp:809-837`；createDriverFactoriesLocked 调用 `LocalPlanner::plan` 并为每条 pipeline 建 PipelineStats：`exec/Task.cpp:867-892`
创建 Driver 并全部入队 | createAndStartDrivers 为非分组 pipeline 创建 Driver 并全部入队：`exec/Task.cpp:894-962`
Driver 结束时 removeDriver | 每个 Driver 结束时调用 `Task::removeDriver()`，把 drivers_ 槽位置空并判断是否全部完成：`exec/Driver.cpp:945`、`exec/Task.cpp:1247-1274`
全部完成后转 kFinished | 全部 Driver 完成且输出已被消费时进入 terminate(kFinished)：`exec/Task.cpp:2041-2071`、`exec/Task.cpp:1305-1307`、`exec/Task.cpp:2021-2032`
出错时转 kFailed | 任一环节出错：`setError()` 记录首个异常后 terminate(kFailed)：`exec/Task.cpp:2978-2994`
terminate 清理资源 | `terminate()` 置终止标志、关闭不在线程上的 Driver、关闭 ExchangeClient、清理桥接与 split promise：`exec/Task.cpp:2273-2449`

## 第 8 章：分配路径：allocate → reserve → allocator

原文小节：`8.5.1`

对齐取整后调预留 | `MemoryPoolImpl::allocate()` 把 size 按池对齐取整后调 `reserve()` `common/memory/MemoryPool.cpp:508-540`
调用分配器分配字节 | 再调 `allocator_->allocateBytes()`；分配失败则回滚预留并抛错 `common/memory/MemoryPool.cpp:508-540`
按线程安全路径记账 | `reserve()` 仅在 `trackUsage_` 时记账，按 `threadSafe_` 选择加锁/无锁路径 `common/memory/MemoryPool.cpp:800-811`
计算预留增量 | `reserveThreadSafe()` 计算 `reservationSizeLocked()`：现有未用预留足够则增量为 0，否则按量化粒度计算增量 `common/memory/MemoryPool.cpp:813-833`、`common/memory/MemoryPool.h:845-852`
增量逐层传播到父池 | 增量非 0 时调 `incrementReservationThreadSafe(requestor, increment)`，先递归到父池；先传播到父池，再 `maybeIncrementReservation()` `common/memory/MemoryPool.h:832-841`、`common/memory/MemoryPool.cpp:857-882`
根池判定容量 | 根池在超容量且不在仲裁中时返回 false `common/memory/MemoryPool.cpp:902-919`
仲裁区内申请增长 | 返回 false 时根池调 `growCapacity(requestor, size)`，在 `MemoryPoolArbitrationSection` 内调 `arbitrator_->growCapacity(this, size)`；该 section 构造时调 `pool_->enterArbitration()`，析构时调 `leaveArbitration()` `common/memory/MemoryPool.cpp:884-891`、`common/memory/MemoryArbitrator.cpp:512-520`
非连续分配记入预留 | 非连续分配走 `allocator_->allocateNonContiguous()`，用回调把实际分配字节数记入预留 `common/memory/MemoryPool.cpp:594-630`

## 第 9 章：读取主流程（split → RowVector）

原文小节：`9.5.1`

创建 DataSource | 9.5.1 步骤1：TableScan 调 `connector_->createDataSource(...)`，再把已收集的动态过滤逐个 `addDynamicFilter`（`exec/TableScan.cpp:316`、`exec/TableScan.cpp:322`）
添加 split | 9.5.1 步骤2、3：普通 `addSplit` 路径直接 `dataSource_->addSplit(split)`（`exec/TableScan.cpp:355`）；预加载路径由 `TableScan::preload` 在 split 中放置 `AsyncSource<DataSource>`，后续经 `setFromDataSource` 移入（`exec/TableScan.cpp:388`、`exec/TableScan.cpp:395`、`exec/TableScan.cpp:350`）
创建 SplitReader | 9.5.1 步骤4：`HiveDataSource::addSplit` 创建 SplitReader 并 `prepareSplit`（`connectors/hive/HiveDataSource.cpp:322`、`connectors/hive/HiveDataSource.cpp:326`）
打开文件建 Reader | 9.5.1 步骤5、6：`SplitReader::createReader` 取文件句柄 → `createBufferedInput` → `getReaderFactory(fileFormat)->createReader`（`connectors/hive/SplitReader.cpp:251`、`connectors/hive/SplitReader.cpp:273`、`connectors/hive/SplitReader.cpp:281`）；`createBufferedInput` 有 cache 时建 CachedBufferedInput，否则建 DirectBufferedInput（`connectors/hive/HiveConnectorUtil.cpp:756`、`connectors/hive/HiveConnectorUtil.cpp:757`、`connectors/hive/HiveConnectorUtil.cpp:770`）
统计判断空 split | 9.5.1 步骤7：`SplitReader::prepareSplit` 用文件统计与分区值判断空 split，再建 RowReader（`connectors/hive/SplitReader.cpp:172`、`connectors/hive/SplitReader.cpp:177`）
逐批读列并过滤 | 9.5.1 步骤8、9、10：TableScan 调 `dataSource_->next(readBatchSize, blockingFuture_)`（`exec/TableScan.cpp:154`）；`HiveDataSource::next` 委托 `splitReader_->next(size, output_)`，后者再调 `baseRowReader_->next`（`connectors/hive/HiveDataSource.cpp:392`、`connectors/hive/SplitReader.cpp:182`）；格式 RowReader 内部由 SelectiveColumnReader 按 ScanSpec 读列并过滤行（`dwio/common/SelectiveColumnReader.h:170`）
评估剩余过滤 | 9.5.1 步骤11：`HiveDataSource::next` 评估 remainingFilter（`connectors/hive/HiveDataSource.cpp:430`）
组装输出行向量 | 9.5.1 步骤11：对通过行 `wrapChild` 组装输出 RowVector（`connectors/hive/HiveDataSource.cpp:457`、`connectors/hive/HiveDataSource.cpp:460`）

## 第 10 章：一个 Flink 标量表达式从 Flink 计划到 velox 函数

原文小节：`10.5`

替换 Calc 物理节点 | Flink 优化后的 Calc 节点被替换为 StreamExecCalc，其 translateToPlanInternal 读取输入/输出 RowType（gluten:gluten-flink/planner/src/main/java/org/apache/flink/table/planner/plan/nodes/exec/stream/StreamExecCalc.java:124）
镜像输入行类型 | LogicalTypeConverter.toVLType 把 Flink RowType 镜像为 velox4j RowType，并以字段名构造 RexConversionContext（gluten:gluten-flink/planner/src/main/java/org/apache/flink/table/planner/plan/nodes/exec/stream/StreamExecCalc.java:128）
选转换器翻译参数 | RexNodeConverter.toTypedExpr 对每个 RexCall 调用 RexCallConverterFactory.getConverter（gluten:gluten-flink/planner/src/main/java/org/apache/gluten/rexnode/RexNodeConverter.java:184）；工厂按 Flink 算子名查表，筛出唯一合适的转换器，如 REPLACE → DefaultRexCallConverter("replace")（gluten:gluten-flink/planner/src/main/java/org/apache/gluten/rexnode/functions/RexCallConverterFactory.java:200）；转换器递归翻译参数并产出 CallTypedExpr(type, inputs, "replace")（gluten:gluten-flink/planner/src/main/java/org/apache/gluten/rexnode/functions/BaseRexCallConverters.java:90）
包装有状态计划节点 | 表达式装入 ProjectNode / FilterNode，再包进 StatefulPlanNode 并交给 GlutenOneInputOperator（gluten:gluten-flink/planner/src/main/java/org/apache/flink/table/planner/plan/nodes/exec/stream/StreamExecCalc.java:149）
运行时组装并提交查询 | 运行时 open() 后组装 Query 并经 JNI createQueryExecutor 提交 JSON（gluten:gluten-flink/runtime/src/main/java/org/apache/gluten/table/runtime/operators/GlutenOneInputOperator.java:147）
反序列化还原计划树 | C++ 侧 ISerializable::deserialize<Query> 还原出 velox core::PlanNode 树，其中函数调用已是 core::CallTypedExpr（velox4j:src/main/cpp/main/velox4j/jni/JniWrapper.cc:125）
编译期按名解析函数 | velox 算子构造表达式集时，ExprCompiler 以函数名依次查 special form、向量函数表、简单函数表（expression/ExprCompiler.cpp:421、expression/ExprCompiler.cpp:435）
命中 flinksql 实现 | 进程启动时 FLINK preset 先注册 sparksql 基线，再以 flinksql 同名覆盖，故解析到的是 flinksql 实现（velox4j:src/main/cpp/main/velox4j/init/Init.cc:232）；Flink TaskManager 启动时把 preset 设为 FLINK 并初始化 velox4j（gluten:gluten-flink/runtime/src/main/java/org/apache/flink/runtime/taskexecutor/TaskManagerRunner.java:511）；对 regexp_extract / replace / like，flinksql 以向量函数注册，命中向量函数表并优先于简单函数（functions/flinksql/registration/StringFunctionsRegistration.cpp:36）
