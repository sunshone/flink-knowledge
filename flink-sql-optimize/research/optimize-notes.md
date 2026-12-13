# Native Flink SQL planner: logical and physical optimization — research notes

Source: `/root/gfv/repos/flink`, branch `release-1.19`, commit `46cbe8bc9d9` (read-only; the only local edit is in `PlannerContext.java:129` and does not shift line numbers).
Runtime evidence: `verify/OptimizeProbe.java` on native Flink 1.19.2, output in `demo-out/demo-output.txt` (case names and sections are quoted below as `case:<section>`).

Path prefixes used below:

- `PL/` = `flink-table/flink-table-planner/src/main/scala/org/apache/flink/table/planner/`
- `PLJ/` = `flink-table/flink-table-planner/src/main/java/org/apache/flink/table/planner/`
- `API/` = `flink-table/flink-table-api-java/src/main/java/org/apache/flink/table/api/`
- `CORE/` = `flink-table/flink-table-api-java/src/main/java/org/apache/flink/table/api/internal/`

Calcite classes (`HepPlanner`, `HepProgramBuilder`, `VolcanoPlanner`, `Programs`, `RelOptRule.convert`, `AbstractConverter`) are library classes: the repo contains no Calcite source, so only the Flink call sites are anchored here. Everything said about their internals is marked **[Calcite, not verified from source]**.

---

## 1. Entry points and call order

| # | Fact | Anchor |
|---|---|---|
| 1.1 | `TableEnvironmentImpl.translate(modifyOperations)` delegates to `planner.translate(modifyOperations)`. | `CORE/TableEnvironmentImpl.java:1295-1297` |
| 1.2 | `PlannerBase.translate` runs the four steps in order: `translateToRel` for every `ModifyOperation` -> `optimize` -> `translateToExecNodeGraph(…, isCompiled = false)` -> `translateToPlan`; `beforeTranslation()`/`afterTranslation()` wrap the sequence. | `PL/delegation/PlannerBase.scala:170-183` |
| 1.3 | `translateToRel` turns one `ModifyOperation` into a tree whose root is a sink (`LogicalSink` via `DynamicSinkUtils.convertSinkToRel`, or `LogicalLegacySink`). | `PL/delegation/PlannerBase.scala:187-316` (`:270-271` for the `DynamicTableSink` case) |
| 1.4 | `PlannerBase.optimize(relNodes)` only delegates: `getOptimizer.optimize(relNodes)` and checks that the number of roots is unchanged. There is also a single-root overload. | `PL/delegation/PlannerBase.scala:319-330` |
| 1.5 | `getOptimizer` is abstract in `PlannerBase`; `StreamPlanner` returns `new StreamCommonSubGraphBasedOptimizer(this)`, `BatchPlanner` returns `new BatchCommonSubGraphBasedOptimizer(this)`. | `PL/delegation/PlannerBase.scala:131`, `PL/delegation/StreamPlanner.scala:77`, `PL/delegation/BatchPlanner.scala:70` |
| 1.6 | `Optimizer` is a trait with one method: `optimize(roots: Seq[RelNode]): Seq[RelNode]`. | `PL/plan/optimize/Optimizer.scala:26-37` |
| 1.7 | `CommonSubGraphBasedOptimizer.optimize` (the whole optimizer pipeline): (a) `QueryHintsResolver.resolve(roots)`; (b) `ClearQueryBlockAliasResolver.resolve`; (c) `doOptimize(roots)` returns the sink blocks; (d) takes `block.getOptimizedPlan` for each block; (e) `expandIntermediateTableScan`; (f) `postOptimize`; (g) `SameRelObjectShuttle` rewrite; (h) `SubplanReuser.reuseDuplicatedSubplan`. | `PL/plan/optimize/CommonSubGraphBasedOptimizer.scala:78-109` |
| 1.8 | Stream `doOptimize`: build the block plan with `RelNodeBlockPlanBuilder.buildRelNodeBlockPlan(roots, tableConfig)`, temporarily set `table.exec.mini-batch.enabled` to `!shouldSkipMiniBatch(sinkBlocks)`, call `optimizeSinkBlocks`, and restore the option in `finally`. | `PL/plan/optimize/StreamCommonSubGraphBasedOptimizer.scala:106-125` |
| 1.9 | `optimizeSinkBlocks`: every sink block gets `updateBeforeRequired = false` and a `MiniBatchInterval` (ProcTime with the configured latency when mini-batch is on, otherwise `MiniBatchIntervalTrait.NONE`). With exactly one sink block the plan is a plain tree: `optimizeTree` is called once and the method returns. | `PL/plan/optimize/StreamCommonSubGraphBasedOptimizer.scala:50-86` |
| 1.10 | With several sink blocks the chain is run three times per block: (1) `optimizeBlock` on every sink block to infer the modify kind; (2) `propagateUpdateKindAndMiniBatchInterval` from parent to child blocks; (3) `resetIntermediateResult`, then the real `optimizeBlock` again. | `PL/plan/optimize/StreamCommonSubGraphBasedOptimizer.scala:87-103` |
| 1.11 | `optimizeBlock(block)`: first optimizes child blocks that have no output yet, then calls `optimizeTree(block.getPlan, …)`; a non-sink block's result is wrapped into an `IntermediateRelTable`, which becomes the block's `newOutputNode` (a `LogicalTableScan` on that table) and `outputTableName`. | `PL/plan/optimize/StreamCommonSubGraphBasedOptimizer.scala:127-164`, `:298-321` |
| 1.12 | `optimizeTree` builds (or fetches) the program and runs it: `calciteConfig.getStreamProgram().getOrElse(FlinkStreamProgram.buildProgram(tableConfig))`, then `programs.optimize(relNode, new StreamOptimizeContext { … })`. | `PL/plan/optimize/StreamCommonSubGraphBasedOptimizer.scala:180-221` (`:186-190` program, `:194-220` context) |
| 1.13 | The context values passed for a sink block: `isBatchMode = false`, `getTableConfig`, `getFunctionCatalog`, `getCatalogManager`, `getModuleManager`, `getRexFactory` (from the root's context), `getFlinkRelBuilder = planner.createRelBuilder`, `isUpdateBeforeRequired = updateBeforeRequired`, `getMiniBatchInterval`, `needFinalTimeIndicatorConversion = isSinkBlock`, `getClassLoader`. | `PL/plan/optimize/StreamCommonSubGraphBasedOptimizer.scala:196-219` |
| 1.14 | `FlinkChainedProgram.optimize` folds over the program names in order and calls `program.optimize(input, context)`; it logs time and plan at debug level. | `PL/plan/optimize/program/FlinkChainedProgram.scala:53-70` |
| 1.15 | `expandIntermediateTableScan` replaces each `TableScan` on an `IntermediateRelTable` by the optimized tree of the child block (the same tree object for the same table). | `PL/plan/optimize/CommonSubGraphBasedOptimizer.scala:135-159` |
| 1.16 | Stream `postOptimize` runs `StreamNonDeterministicPhysicalPlanResolver.resolvePhysicalPlan` (validation/rewrite for non-deterministic updates). | `PL/plan/optimize/StreamCommonSubGraphBasedOptimizer.scala:340-342` |
| 1.17 | The optimized roots are handed to `translateToExecNodeGraph`, which checks that every root is a `FlinkPhysicalRel`, calls `new ExecNodeGraphGenerator().generate(roots, isCompiled)` and then applies the mode's `ExecNodeGraphProcessor`s (stream: none). | `PL/delegation/PlannerBase.scala:337-360`, `PL/delegation/StreamPlanner.scala:79` |
| 1.18 | `ExecNodeGraphGenerator.generate` walks each root depth-first (inputs first), calls `rel.translateToExecNode(isCompiled)`, connects `ExecEdge`s and memoizes by `FlinkPhysicalRel` identity. | `PLJ/plan/nodes/exec/ExecNodeGraphGenerator.java:51-82` |
| 1.19 | EXPLAIN uses the same methods: `getExplainGraphs` runs `translateToRel` -> `optimize` -> `translateToExecNodeGraph` -> `translateToPlan`; `StreamPlanner.explain` prints the unoptimized roots under `== Abstract Syntax Tree ==` (`EXPPLAN_ATTRIBUTES`), the optimized roots under `== Optimized Physical Plan ==` (`DIGEST_ATTRIBUTES`, plus `changelogMode` with `ExplainDetail.CHANGELOG_MODE`) and the ExecNode graph under `== Optimized Execution Plan ==`. | `PL/delegation/PlannerBase.scala:505-546`, `PL/delegation/StreamPlanner.scala:95-158` |
| 1.20 | When EXPLAIN prints a node it strips the `StreamPhysical` prefix (so `StreamPhysicalExchange` is printed as `Exchange`); with `withChangelogTraits` it appends `changelogMode=[…]`. | `PL/plan/utils/RelTreeWriterImpl.scala:89-95`, `:117-123` |

Evidence: `case_filter_agg:ast` (tree of `LogicalSink`/`LogicalFilter`/`LogicalAggregate`/…), `case_filter_agg:optimized` (`Sink`/`Calc`/`GroupAggregate`/`Exchange`/`TableSourceScan`), `case_filter_agg:optimized_rel` (same plan with class names `StreamPhysical…`).

---

## 2. The block plan

| # | Fact | Anchor |
|---|---|---|
| 2.1 | `RelNodeBlockPlanBuilder.buildRelNodeBlockPlan(sinkNodes, tableConfig)`: expands `QueryOperationCatalogViewTable` scans with `ExpandTableScanShuttle`; **one root -> one block covering the whole tree** (nothing else is done); several roots -> optional digest-based reuse, then the builder cuts the DAG. | `PL/plan/optimize/RelNodeBlock.scala:387-404` |
| 2.2 | The builder is private to the companion object and holds `node2Wrapper` and `node2Block` (`IdentityHashMap`s) and the union-all flag. | `PL/plan/optimize/RelNodeBlock.scala:226-232` |
| 2.3 | `buildRelNodeBlockPlan`: (1) `buildRelNodeWrappers` for every sink (records each node's parents by identity); (2) `buildBlockOutputNodes`; (3) `buildBlock` per sink -> sink block. | `PL/plan/optimize/RelNodeBlock.scala:242-251` |
| 2.4 | `RelNodeWrapper` stores `parentNodes`, `blockOutputNodes` (the block outputs the node's data reaches) and `visitedParentNodes`; a node is a break-point when `hasMultipleBlockOutputNodes` (its data reaches more than one block output); `getBlockOutputNode` returns the node itself in that case. | `PL/plan/optimize/RelNodeBlock.scala:179-223` |
| 2.5 | `buildBlockOutputNodes` visits a node only when all its parents have been visited; a node with several block outputs starts a new block output for its inputs. | `PL/plan/optimize/RelNodeBlock.scala:308-349` |
| 2.6 | `buildBlock`: at a valid break-point a child block (`node2Block.getOrElseUpdate(node, new RelNodeBlock(node))`) is created and attached with `addChild`; otherwise the walk continues in the current block. | `PL/plan/optimize/RelNodeBlock.scala:253-279` |
| 2.7 | Not every node can be a break-point (`isValidBreakPoint`): never `TableFunctionScan`/`Snapshot`; a UNION ALL only when `table.optimizer.union-all-as-breakpoint-enabled` is true; a `Project` only if it computes no window group function; an `Aggregate` only if no group key comes from a window column of its input `Project`. Reason: these operators become one composite physical node. | `PL/plan/optimize/RelNodeBlock.scala:281-306`, `:41-58` |
| 2.8 | What `RelNodeBlock` stores: `outputNode` (constructor value), `childBlocks`, `newOutputNode`, `outputTableName`, `optimizedPlan`, `updateBeforeRequired` (false until some parent requires it; `setUpdateBeforeRequired(true)` can only switch it on), `miniBatchInterval`. `getPlan` returns the tree of `outputNode` with every child block replaced by the child's `newOutputNode`. | `PL/plan/optimize/RelNodeBlock.scala:93-176` (`getPlan` `:161-174`) |
| 2.9 | The scaladoc example: two sinks over one join produce three blocks, the join is the break-point, the shared block is the child of both sink blocks. | `PL/plan/optimize/RelNodeBlock.scala:60-87` |
| 2.10 | Options that change the split or the sharing: `table.optimizer.union-all-as-breakpoint-enabled` (default `true`), `table.optimizer.reuse-optimize-block-with-digest-enabled` (experimental, default `false`): with it, sub-plans with equal digest are merged into the same objects before the cut. | `PL/plan/optimize/RelNodeBlock.scala:353-375`, `:414-425` |
| 2.11 | Sharing that is independent of blocks: `table.optimizer.reuse-sub-plan-enabled` (default `true`) and `table.optimizer.reuse-source-enabled` (default `true`) control `SubplanReuser.reuseDuplicatedSubplan`, which after optimization replaces duplicated sub-plans (same digest) by one and the same `RelNode` object. | `API/config/OptimizerConfigOptions.java:88-103`, `PL/plan/reuse/SubplanReuser.scala:55-74`, `:208-238` |
| 2.12 | Before that reuse step, `SameRelObjectShuttle` copies every node that is reachable twice, so that the later DAG reuse (which works on objects, not digests) is correct. | `PL/plan/optimize/CommonSubGraphBasedOptimizer.scala:98-101`, `PL/plan/utils/RelShuttles.scala:175-193` |
| 2.13 | Batch has no update-kind/mini-batch handling: `doOptimize` builds the block plan and runs `optimizeBlock` on each root block once. | `PL/plan/optimize/BatchCommonSubGraphBasedOptimizer.scala:40-71` |

Evidence (`case_blocks`): two INSERTs in one `StatementSet` that share one Table API `Table` object.

- `case_blocks:roots` — the two unoptimized trees contain different `RelNode` objects for the shared part (ids `15766-15767` vs `15771-15772`).
- `case_blocks:blocks` — with the default configuration the builder returns 2 sink blocks, each with `children = 0`.
- `case_blocks:blocks_digest` — with `table.optimizer.reuse-optimize-block-with-digest-enabled=true` each sink block has one child block whose `outputNode` is `LogicalFilter(condition=[>($2, 10)])`.
- `case_blocks:optimized`, `case_blocks:shared_nodes` — in the default configuration both optimized roots reach the same `Calc` (id 17171) and `TableSourceScan` (id 17164): the sharing is produced by the post-optimization sub-plan reuse, not by the block plan.
- `case_blocks:optimized_digest` — with digest-based block reuse on, the shared part is optimized first (ids 54350/54343, lower than the sink-block nodes) and the final plan equals the default one (`两种配置下的最终计划是否相同: true`).

Not verified at runtime: the three-pass multi-block path of 1.10 with a child block inside the real optimizer (the probe only calls the block-plan builder directly and runs `optimize` on roots; with the option on, the optimizer did take the child-block route, but its intermediate passes were not printed).

---

## 3. The program chain (`FlinkStreamProgram.buildProgram`)

Facts about the construction:

| # | Fact | Anchor |
|---|---|---|
| 3.1 | `buildProgram(tableConfig: ReadableConfig): FlinkChainedProgram[StreamOptimizeContext]` adds the groups with `addLast(name, program)`; the group names are constants of the object. | `PL/plan/optimize/program/FlinkStreamProgram.scala:29-45`, `:321` |
| 3.2 | The chain is rebuilt for every `optimizeTree` call (so a configuration change between statements takes effect); a user can replace it through `CalciteConfig` (`replaceStreamProgram`), fetched by `TableConfigUtils.getCalciteConfig`. | `PL/plan/optimize/StreamCommonSubGraphBasedOptimizer.scala:188-189`, `PL/calcite/CalciteConfig.scala:52-64`, `:121-127`, `PLJ/utils/TableConfigUtils.java:90-95` |
| 3.3 | The chain has 12 `addLast` calls of which one is conditional: 11 groups by default, 12 with `table.optimizer.join-reorder-enabled` (default `false`). | `PL/plan/optimize/program/FlinkStreamProgram.scala:44-322`, `:208`, `API/config/OptimizerConfigOptions.java:133-139` |
| 3.4 | Programs are of three kinds: Hep rule-set programs (`FlinkHepRuleSetProgram`, created with `FlinkHepRuleSetProgramBuilder`: execution type, match order, rule set), Volcano programs (`FlinkVolcanoProgram`, rule set plus required output traits), and custom programs (classes implementing `FlinkOptimizeProgram`); groups (`FlinkGroupProgram`) hold an ordered list of sub-programs with a description and repeat them `iterations` times. | `PL/plan/optimize/program/FlinkHepRuleSetProgram.scala:42-79`, `FlinkVolcanoProgram.scala:38-96`, `FlinkGroupProgram.scala:38-81`, `FlinkOptimizeProgram.scala:29-33` |
| 3.5 | `FlinkGroupProgram.optimize` repeats `iterations` times the sequence of its sub-programs (`programs.foldLeft(input)`); it returns the input unchanged when there are no sub-programs. | `PL/plan/optimize/program/FlinkGroupProgram.scala:46-70` |
| 3.6 | The chain can be edited: `addFirst`, `addLast`, `addBefore`, `remove`, `get`, `getFlinkRuleSetProgram` (the latter to update the rules of an existing rule-set program). | `PL/plan/optimize/program/FlinkChainedProgram.scala:72-158` |

Groups in order (stream, default configuration; evidence `case_join_reorder_off:program_chain`, which prints `program groups: 11`, and `case_join_reorder_on:program_chain`, `program groups: 12`):

| idx | name | kind (from the probe) | rules / sub-programs | source | one effect visible in a plan |
|---|---|---|---|---|---|
| 0 | `subquery_rewrite` | GROUP, 4 Hep sub-programs | TABLE_REF_RULES (1 rule) "convert table references before rewriting sub-queries to semi-join"; SEMI_JOIN_RULES (5) "rewrite sub-queries to semi-join"; TABLE_SUBQUERY_RULES (3, RULE_COLLECTION) "sub-queries remove"; TABLE_REF_RULES (1) "convert table references after sub-queries removed" — all BOTTOM_UP | `FlinkStreamProgram.scala:47-87`; rule sets `FlinkStreamRuleSets.scala:34-47`, `:64-66` | `product IN (SELECT …)` becomes `LogicalJoin(joinType=[semi])` (`case_subquery:groups` step `[0] … .2`, `case_subquery:rules`) |
| 1 | `temporal_join_rewrite` | GROUP, 2 Hep sub-programs | EXPAND_PLAN_RULES (5) "convert correlate to temporal table join"; POST_EXPAND_CLEAN_UP_RULES (1) "convert enumerable table scan" | `FlinkStreamProgram.scala:89-111`; `FlinkStreamRuleSets.scala:53-61` | unchanged in all probe cases (no temporal join / lookup join) |
| 2 | `decorrelate` | GROUP: Hep (PRE_DECORRELATION_RULES, 1 rule: `CorrelateSortToRankRule`) + custom `FlinkDecorrelateProgram` | — | `FlinkStreamProgram.scala:113-129`; `FlinkStreamRuleSets.scala:68-71`; `FlinkDecorrelateProgram.scala:38-98` | unchanged in all probe cases; the program calls Calcite's `RelDecorrelator.decorrelateQuery` and throws when a correlate variable survives in a Filter/Project/Join |
| 3 | `default_rewrite` | Hep, RULE_SEQUENCE, BOTTOM_UP, 27 rules | DEFAULT_REWRITE_RULES: predicate simplification, coalesce simplification, expression reduction, window-agg rewrite (`StreamLogicalWindowAggregateRule`), `PROJECT_TO_LOGICAL_PROJECT_AND_WINDOW`, window properties rules, `FILTER_MERGE`, `LogicalUnnestRule`, … | `FlinkStreamProgram.scala:131-140`; `FlinkStreamRuleSets.scala:73-134` | `ProjectToLogicalProjectAndWindowRule` turns `rownum=[ROW_NUMBER() OVER (…)]` in a Project into a `LogicalWindow` node (`case_rank:groups` `[3]`, `case_rank:rules`); `ProjectReduceExpressionsRule` turns `category=[$0]` into the constant `CAST('book' …)` when a filter fixes the value (`case_filter_join:rules`) |
| 4 | `predicate_pushdown` | GROUP of 3 sub-programs; the first is a nested GROUP with `iterations = 5` | (a) "predicate rewrite": "join predicate rewrite" (JOIN_PREDICATE_REWRITE_RULES, 1 rule) + "filter rules" (FILTER_PREPARE_RULES, 14 rules, RULE_COLLECTION), repeated 5 times; (b) "push predicate into table scan": partition push-down (2) then filter push-down (2); (c) "prune empty after predicate push down" (7) | `FlinkStreamProgram.scala:142-205` (`:168` iterations); `FlinkStreamRuleSets.scala:137-189` | `FilterAggregateTransposeRule` pushes `category = 'book'` below the Aggregate and leaves `SUM(sales) > 20` above it (`case_filter_agg:groups` `[4] … .1.2@1`, `case_filter_agg:rules`); `FlinkFilterIntoJoinRule` pushes both filters into the join inputs (`case_filter_join:groups` `[4] … .1.2@1`, `case_filter_join:rules`); `FlinkFilterProjectTransposeRule` moves the filter below the Project (`case_project:rules`) |
| 5 | `join_reorder` (only when enabled) | GROUP: Hep "merge join into MultiJoin" (JOIN_REORDER_PREPARE_RULES, 3, RULE_COLLECTION) + Hep "do join reorder" (JOIN_REORDER_RULES, 2, RULE_SEQUENCE) | — | `FlinkStreamProgram.scala:207-231`; `FlinkStreamRuleSets.scala:214-228` | the join tree `(big ⋈ mid) ⋈ small` becomes `MultiJoin`, then `(mid ⋈ small) ⋈ big` plus a Project that restores the column order (`case_join_reorder_on:groups` `[5] … .1` and `.2`, `case_join_reorder_on:rules`) |
| 6 | `project_rewrite` (idx 5 without join reorder) | Hep, RULE_COLLECTION, BOTTOM_UP, 8 rules | PROJECT_RULES: `PROJECT_FILTER_TRANSPOSE`, `FlinkProjectJoinTransposeRule`, `ProjectSemiAntiJoinTransposeRule`, `FlinkProjectMergeRule`, `PROJECT_REMOVE`, `AGGREGATE_PROJECT_PULL_UP_CONSTANTS`, `PROJECT_SET_OP_TRANSPOSE`, `ProjectWindowTableFunctionTransposeRule` | `FlinkStreamProgram.scala:233-241`; `FlinkStreamRuleSets.scala:191-212` | `FlinkProjectJoinTransposeRule` pushes the projection into both join inputs (`Project(product=[$1], sales=[$2])` on the left, `Project(product=[$0], price=[$1])` on the right, `case_filter_join:groups` `[5]`, `case_filter_join:rules`); `FlinkProjectMergeRule` merges two Projects and drops the unused columns (`case_project:groups` `[5]`) |
| 7 | `logical` (LOGICAL) | **Volcano**, 79 rules, required output trait `FlinkConventions.LOGICAL` | LOGICAL_OPT_RULES = FILTER_RULES + PROJECT_RULES + PRUNE_EMPTY_RULES + LOGICAL_RULES (36: scan push-down rules, sort/union/aggregate/calc merge rules, semi-anti-join transpose, set-operator rewrites) + LOGICAL_CONVERTERS (23 `ConverterRule`s, one per logical node) | `FlinkStreamProgram.scala:243-250`; `FlinkStreamRuleSets.scala:230-337` (`LOGICAL_CONVERTERS` `:302-327`) | `LogicalFilter` + `LogicalProject` become one `FlinkLogicalCalc`; every node gets the `FlinkLogical` prefix (`case_filter_agg:groups` `[6]`); Filter/Project over `LogicalWindow` become `FlinkLogicalOverAggregate` + `FlinkLogicalCalc` (`case_rank:groups` `[6]`) |
| 8 | `logical_rewrite` (LOGICAL_REWRITE) | GROUP of 2 Hep programs (both RULE_SEQUENCE, BOTTOM_UP) | LOGICAL_REWRITE (35 rules: watermark push-down into the scan, `FlinkLogicalRankRule`, `CalcRankTransposeRule`, `SplitAggregateRule`, Python/async calc split rules, …) and `EventTimeTemporalJoinRewriteRule.EVENT_TIME_TEMPORAL_JOIN_REWRITE_RULES` (8 rules) | `FlinkStreamProgram.scala:252-270`; `FlinkStreamRuleSets.scala:339-417` | `FlinkLogicalRankRuleForRangeEnd` turns `FlinkLogicalCalc(where=[<=(w0$o0, 2)])` over `FlinkLogicalOverAggregate` into `FlinkLogicalRank(rankType=[ROW_NUMBER], rankRange=[rankStart=1, rankEnd=2], partitionBy=[category], orderBy=[sales DESC])` (`case_rank:groups` `[7] … .1`, `case_rank:rules`); unchanged in every other probe case (the watermark case keeps its `WatermarkAssigner` node because its watermark expression is `rt - INTERVAL '5' SECOND`) |
| 9 | `time_indicator` (TIME_INDICATOR) | custom `FlinkRelTimeIndicatorProgram` | — | `FlinkStreamProgram.scala:272-273`; `FlinkRelTimeIndicatorProgram.scala:31-37`; `PLJ/calcite/RelTimeIndicatorConverter.java:116-129` | no visible change in any probe case (`replay_check` compares digests that include row types) |
| 10 | `physical` (PHYSICAL) | **Volcano**, 47 rules, required output trait `FlinkConventions.STREAM_PHYSICAL` | PHYSICAL_OPT_RULES: `FlinkCalcMergeRule.STREAM_PHYSICAL_INSTANCE`, `FlinkExpandConversionRule.STREAM_INSTANCE`, one `StreamPhysicalXxxRule` per operator, sink rules | `FlinkStreamProgram.scala:275-282`; `FlinkStreamRuleSets.scala:419-482` | all nodes become `StreamPhysical…`; `StreamPhysicalExchange(distribution=[hash[category]])` appears below the aggregate and below each join input (`case_filter_agg:groups` `[9]`, `case_filter_join:groups` `[9]`); the Rank node is created with `strategy=[UndefinedStrategy]` (`case_rank:groups` `[9]`) |
| 11 | `physical_rewrite` (PHYSICAL_REWRITE) | GROUP of 5 sub-programs: Hep "watermark transpose" (2, RULE_COLLECTION, BOTTOM_UP), custom "Changelog mode inference", custom "Initialization for mini-batch interval inference", Hep "mini-batch interval rules" (1, RULE_SEQUENCE, **TOP_DOWN**), Hep "physical rewrite" (4, RULE_COLLECTION, BOTTOM_UP) | WATERMARK_TRANSPOSE_RULES = `WatermarkAssignerChangelogNormalizeTransposeRule.WITH_CALC`/`WITHOUT_CALC`; `FlinkChangelogModeInferenceProgram`; `FlinkMiniBatchIntervalTraitInitProgram`; MINI_BATCH_RULES = `MiniBatchIntervalInferRule`; PHYSICAL_REWRITE = `TwoStageOptimizedAggregateRule`, `IncrementalAggregateRule`, `TwoStageOptimizedWindowAggregateRule`, `PushCalcPastChangelogNormalizeRule` | `FlinkStreamProgram.scala:284-319`; `FlinkStreamRuleSets.scala:484-506` | `changelogMode` traits appear on every node (`case_project:groups` `[10] … .2`: `changelogMode=[I]`); Rank strategy `UndefinedStrategy` -> `AppendFastStrategy` (`case_rank:groups` `[10] … .2`); `MiniBatchAssigner(interval=[5000ms], mode=[ProcTime])` inserted (`case_minibatch:groups` `[10] … .4`); aggregate split into `LocalGroupAggregate` + `GlobalGroupAggregate` (`case_minibatch:groups` `[10] … .5`); `WatermarkAssigner` moved below `ChangelogNormalize` and `Exchange` (`case_watermark_transpose:groups` `[10] … .1`) |

Notes on the table:

- The index column follows the default chain; with join reorder enabled every later group shifts by one (the probe labels use the real index: `[6] project_rewrite`, `[7] logical`, `[8] logical_rewrite`, `[9] time_indicator`, `[10] physical`, `[11] physical_rewrite` in `case_join_reorder_on:groups`).
- The rule counts (79 and 47 for the two Volcano programs, 27/14/8/35/2/1/4 for the Hep rule sets) are printed by the probe; they agree with counting the entries of the rule sets in `FlinkStreamRuleSets.scala` (LOGICAL_OPT_RULES lists 80 entries, one of which — `AGGREGATE_PROJECT_PULL_UP_CONSTANTS`, `:206` and `:261` — is a duplicate that `FlinkRuleSetProgram.add` skips, `FlinkRuleSetProgram.scala:39-47`).
- Rule names come from the probe's `rules` sections (each rule of the named Hep program applied alone to the plan in front of that program).

Replay reliability: the probe replays the chain program by program (sub-program by sub-program inside groups) with the planner's own chain and context values; for all 9 replayed cases the final plan equals `PlannerBase.optimize(root)` (`replay_check` = `true`). Two caveats: the replay covers a single sink block only (no child blocks, no multi-pass of 1.10), and `FlinkRelOptUtil.getDigest` (used to detect a change) contains node attributes, changelog traits and row types but not `MiniBatchIntervalTrait` (`FlinkRelOptUtil.scala:193-210`), so the trait-init sub-program always shows as `unchanged`.

Other configuration switches found on this path:

| Switch | Effect | Anchor |
|---|---|---|
| `table.optimizer.join-reorder-enabled` (default false) | adds/removes the `join_reorder` group | `FlinkStreamProgram.scala:208`, `OptimizerConfigOptions.java:133-139` |
| `table.optimizer.bushy-join-reorder-threshold` (default 12) | `FlinkJoinReorderRule` uses the bushy reorder for at most this many join inputs, otherwise `LoptOptimizeJoinRule` | `PLJ/plan/rules/logical/FlinkJoinReorderRule.java:78-91`, `OptimizerConfigOptions.java:141-146` |
| `table.optimizer.union-all-as-breakpoint-enabled` (default true), `table.optimizer.reuse-optimize-block-with-digest-enabled` (default false), `table.optimizer.reuse-sub-plan-enabled` (default true), `table.optimizer.reuse-source-enabled` (default true) | block plan and sub-plan reuse, see section 2 | see section 2 |
| `table.exec.mini-batch.enabled` (default false), `…allow-latency`, `…size` (default -1, must be positive when enabled) | decides the `MiniBatchInterval` of the sink block, whether `MiniBatchAssigner` nodes are inserted, and whether `TwoStageOptimizedAggregateRule` fires; the optimizer switches the flag off for a plan whose blocks contain only Filter/Project/TableScan/Calc/Values/Sink/UNION ALL nodes | `StreamCommonSubGraphBasedOptimizer.scala:59-71`, `:110-124`, `PL/plan/utils/FlinkRexUtil.scala:97-101`, `API/config/ExecutionConfigOptions.java:394-397`, `:419-429` |
| a user `CalciteConfig` (`tableConfig.setPlannerConfig`) | replaces the whole stream or batch program | `CalciteConfig.scala:52-64`, `:121-127` |

---

## 4. Logical groups in detail: representative rules and what they match

| Rule | Where it is registered | What it matches / does | Evidence |
|---|---|---|---|
| `FlinkSubQueryRemoveRule.FILTER` (inside `SEMI_JOIN_RULES`, sub-program "rewrite sub-queries to semi-join") | `FlinkStreamRuleSets.scala:34-40`, `FlinkSubQueryRemoveRule.scala:50`, `:471-473` | rewrites a sub-query inside a Filter (`IN (SELECT …)`) into a semi/anti join; the probe shows the `LogicalFilter(condition=[IN($1, {…})])` replaced by `LogicalJoin(condition=[=($1, $3)], joinType=[semi])` | `case_subquery:ast`, `case_subquery:groups` `[0] … .2`, `case_subquery:rules` (`[0] subquery_rewrite.1`: `FlinkSubQueryRemoveRule [FlinkSubQueryRemoveRule:Filter]`, other 4 rules unchanged alone) |
| `CoreRules.FILTER_SUB_QUERY_TO_CORRELATE`, `PROJECT_SUB_QUERY_TO_CORRELATE`, `JOIN_SUB_QUERY_TO_CORRELATE` (`TABLE_SUBQUERY_RULES`) | `FlinkStreamRuleSets.scala:42-47` | Calcite rules that turn the remaining sub-queries into correlates (needed before decorrelation) | unchanged in the probe (the IN was already a semi join) |
| `EnumerableToLogicalTableScan` (`TABLE_REF_RULES`, `POST_EXPAND_CLEAN_UP_RULES`) | `FlinkStreamRuleSets.scala:61-66` | converts table references created by sub-query rewriting into `LogicalTableScan` | unchanged in the probe |
| `CorrelateSortToRankRule` (`PRE_DECORRELATION_RULES`) | `FlinkStreamRuleSets.scala:68-71` | solid rewrite before decorrelation | not exercised |
| `FlinkDecorrelateProgram` | `FlinkDecorrelateProgram.scala:38-98` | `RelDecorrelator.decorrelateQuery(root)`, then throws `TableException("unexpected correlate variable …")` if a correlate variable is left in a Filter, Project or Join (inputs of `Uncollect` are ignored) | unchanged in the probe |
| `CoreRules.PROJECT_REDUCE_EXPRESSIONS` (`REDUCE_EXPRESSION_RULES`) | `FlinkStreamRuleSets.scala:73-79` | reduces constant expressions in projects; in the probe it replaced `category=[$0]` with `CAST('book' AS VARCHAR(2147483647))` once the filter fixed the value | `case_filter_join:rules` (`ProjectReduceExpressionsRule [ReduceExpressionsRule(Project)]`) |
| `CoreRules.PROJECT_TO_LOGICAL_PROJECT_AND_WINDOW` | `FlinkStreamRuleSets.scala:112-113` | slices a Project that contains window aggregate calls: a `LogicalWindow` node is created | `case_rank:rules` (`ProjectToLogicalProjectAndWindowRule [ProjectToWindowRule:project]`) |
| `StreamLogicalWindowAggregateRule`, `WindowPropertiesRules.WINDOW_PROPERTIES_RULE`/`_HAVING_RULE` | `FlinkStreamRuleSets.scala:110-115` | rewrite of window aggregates and window property functions for stream | not exercised |
| `FlinkFilterJoinRule.FILTER_INTO_JOIN` | `FlinkStreamRuleSets.scala:138-139`, `PLJ/plan/rules/logical/FlinkFilterJoinRule.java:79-85`, `:499-541` | operand `Filter` over `Join` with any inputs (`:526-535`); pushes the filter into the join; `matches` refuses an event-time temporal join (`:506-510`) | `case_filter_join:groups` `[4] … .1.2@1`, `case_filter_join:rules` |
| `FlinkFilterJoinRule.JOIN_CONDITION_PUSH` | `FlinkStreamRuleSets.scala:140-141`, `FlinkFilterJoinRule.java:72-77` | for inner/left/right joins pushes a predicate that references only one side into the other side when a join equality allows it (`… ON a1 = a2 AND a1 = 2` -> `a2 = 2`) | in `case_join_reorder_*:groups` `[4] … .1.2@1` the filter on `big_src` gains `>(b, 10)`, derived from `d > 10` and `b = d`; the single-rule trace lists only `FlinkFilterIntoJoinRule` because the derivation needs the pushed filter to exist first |
| `JoinDependentConditionDerivationRule` (alone in `JOIN_PREDICATE_REWRITE_RULES`) | `FlinkStreamRuleSets.scala:151-153`, `PL/plan/rules/logical/JoinDependentConditionDerivationRule.scala:31-62` | inner join only; derives extra conjuncts from OR conditions so that `FlinkFilterJoinRule` can push them; "can only be used in HepPlanner with RULE_SEQUENCE" | unchanged alone in the probe |
| `CoreRules.FILTER_AGGREGATE_TRANSPOSE` (`FILTER_RULES`) | `FlinkStreamRuleSets.scala:142-143` | pushes a Filter above an Aggregate below it for the conjuncts that reference only group keys | `case_filter_agg:groups` `[4] … .1.2@1`, `case_filter_agg:rules` (`FilterAggregateTransposeRule`) |
| `FlinkFilterProjectTransposeRule` (`FILTER_RULES`) | `FlinkStreamRuleSets.scala:144-145`, `PLJ/plan/rules/logical/FlinkFilterProjectTransposeRule.java:34-61` | extends Calcite's `FilterProjectTransposeRule`; does not transpose when the filter references a column computed by a non-deterministic expression (`:46-60`) | `case_project:rules` (`FlinkFilterProjectTransposeRule`) |
| `CoreRules.FILTER_SET_OP_TRANSPOSE`, `CoreRules.FILTER_MERGE` (`FILTER_RULES`) | `FlinkStreamRuleSets.scala:146-148` | filter past set-ops; merges adjacent filters | not isolated in the probe |
| `PushPartitionIntoTableSourceScanRule`, `PushFilterIntoTableSourceScanRule` (+ legacy variants) | `FlinkStreamRuleSets.scala:165-178` | push partition predicates / filters into the scan (supported sources only) | unchanged in the probe (datagen) |
| `PruneEmptyRules.*`, `FlinkPruneEmptyRules.JOIN_RIGHT_INSTANCE` | `FlinkStreamRuleSets.scala:180-189` | removes operators whose input is provably empty | not exercised |
| `CoreRules.PROJECT_FILTER_TRANSPOSE` (`PROJECT_RULES`) | `FlinkStreamRuleSets.scala:193-194` | pushes a projection past a filter | `case_filter_agg:rules` (`ProjectFilterTransposeRule`) |
| `FlinkProjectJoinTransposeRule`, `ProjectSemiAntiJoinTransposeRule` | `FlinkStreamRuleSets.scala:196-201` | pushes a projection to the children of a join (all expressions, to keep time indicators right) / of a semi or anti join | `case_filter_join:rules` (`FlinkProjectJoinTransposeRule`); in `case_subquery:groups` `[5]` the project on the semi join disappears |
| `FlinkProjectMergeRule`, `CoreRules.PROJECT_REMOVE`, `CoreRules.AGGREGATE_PROJECT_PULL_UP_CONSTANTS`, `CoreRules.PROJECT_SET_OP_TRANSPOSE`, `ProjectWindowTableFunctionTransposeRule` | `FlinkStreamRuleSets.scala:202-211`, `PLJ/plan/rules/logical/FlinkProjectMergeRule.java:29-47` | merge two Projects (only if every non-deterministic expression of the lower one is used at most once above), remove an identity Project, pull constants out of an aggregate key, project past a Union / a window table function | `case_project:rules` (`FlinkProjectMergeRule`), `case_rank:rules` (`ProjectRemoveRule`), `case_subquery:rules` (`ProjectRemoveRule`) |
| `FlinkJoinToMultiJoinRule`, `CoreRules.PROJECT_MULTI_JOIN_MERGE`, `CoreRules.FILTER_MULTI_JOIN_MERGE` (`JOIN_REORDER_PREPARE_RULES`); `RewriteMultiJoinConditionRule`, `FlinkJoinReorderRule` (`JOIN_REORDER_RULES`) | `FlinkStreamRuleSets.scala:213-228`, `FlinkJoinReorderRule.java:34-55`, `:78-91` | merge the join tree (with projects and filters) into one `LogicalMultiJoin`, then reorder | `case_join_reorder_on:rules` (`[5] join_reorder.0`: `FlinkJoinToMultiJoinRule`; `[5] join_reorder.1`: `FlinkJoinReorderRule`) |
| `FlinkLogicalXxx.CONVERTER` / `STREAM_CONVERTER` (23 `ConverterRule`s in `LOGICAL_CONVERTERS`) | `FlinkStreamRuleSets.scala:301-327`, e.g. `PL/plan/nodes/logical/FlinkLogicalCalc.scala:53-68` | each matches one Calcite logical node with `Convention.NONE` and converts it to the `FlinkLogical…` node with trait `FlinkConventions.LOGICAL` (`RelOptRule.convert(calc.getInput, FlinkConventions.LOGICAL)`, `:55-59`) | `case_*:groups` `[6]`: every node name gets the `FlinkLogical` prefix |
| `FlinkFilterCalcMergeRule`, `FlinkProjectCalcMergeRule`, `CoreRules.FILTER_TO_CALC`, `CoreRules.PROJECT_TO_CALC`, `FlinkCalcMergeRule` (`LOGICAL_RULES`) | `FlinkStreamRuleSets.scala:282-287` | merge Filter + Project into one Calc | `case_filter_agg:groups` `[6]`: `FlinkLogicalCalc(select=[category, total, cnt], where=[>(total, 20)])` and `FlinkLogicalCalc(select=[CAST('book' …) AS category, sales], where=[=(category, 'book')])` |
| `PushProjectIntoTableSourceScanRule`, `PushFilterIntoTableSourceScanRule`, `PushLimitIntoTableSourceScanRule`, `ProjectWatermarkAssignerTransposeRule`, … (`LOGICAL_RULES`) | `FlinkStreamRuleSets.scala:231-248` | scan-side push-down (only for sources that support it) | unchanged in the probe: the scan keeps `fields=[category, product, sales]` |
| `FlinkLogicalRankRule.INSTANCE` (`FlinkLogicalRankRuleForRangeEnd`) and `CONSTANT_RANGE_INSTANCE` (`FlinkLogicalRankRuleForConstantRange`) | `FlinkStreamRuleSets.scala:344-345`, `PL/plan/rules/logical/FlinkLogicalRankRule.scala:39-41`, `:152-208`, `:217-266`, `:268-270` | operand `FlinkLogicalCalc` over `FlinkLogicalOverAggregate` over any; `matches` requires exactly one window group with one `SqlRankFunction`, frame `UNBOUNDED PRECEDING … CURRENT ROW`, a Calc condition from which `RankUtil.extractRankRange` can extract a rank range, and a remaining predicate that does not touch the rank column; the constant-range variant accepts only `RANK`; `onMatch` creates `FlinkLogicalRank` with partition keys, order keys, `RankType`, `RankRange` and keeps a Calc on top for the remaining predicate | `case_rank:groups` `[7] … .1`, `case_rank:rules` (`FlinkLogicalRankRuleForRangeEnd`) |
| `CalcRankTransposeRule` | `FlinkStreamRuleSets.scala:346-347`, `PL/plan/rules/logical/CalcRankTransposeRule.scala:40-92` | operand `FlinkLogicalCalc` over `FlinkLogicalRank`; applies only when the Calc does not use all columns of the Rank input (`matches`, `:45-53`); inserts a Project below the Rank so that fewer columns flow into it | unchanged in the probe (all columns are used) |
| `PushWatermarkIntoTableSourceScanAcrossCalcRule`, `PushWatermarkIntoTableSourceScanRule` | `FlinkStreamRuleSets.scala:341-343` | push a rowtime computed in a Calc, and the watermark strategy, into the scan | not exercised in the delivered output (`case_watermark_transpose:groups` `[7] … .1` is `unchanged`); see the note on the earlier probe variant in section 11 |
| `SplitAggregateRule`, `TemporalJoinRewriteWithUniqueKeyRule`, `FlinkCalcMergeRule`, `RedundantRankNumberColumnRemoveRule`, `FlinkLogicalCalcRemoveRule`, `PushFilterInCalcIntoTableSourceScanRule`, `PythonCalcSplitRule.*`, `AsyncCalcSplitRule.*` | `FlinkStreamRuleSets.scala:350-416` | stream-specific logical rewrites (distinct-aggregate split, python/async call isolation, …) | not exercised |

---

## 5. Physical groups in detail

### 5.1 The PHYSICAL Volcano program

| # | Fact | Anchor |
|---|---|---|
| 5.1.1 | `PHYSICAL` is a `FlinkVolcanoProgram` with `PHYSICAL_OPT_RULES` and `setRequiredOutputTraits(Array(FlinkConventions.STREAM_PHYSICAL))`. | `FlinkStreamProgram.scala:275-282` |
| 5.1.2 | `FlinkConventions.STREAM_PHYSICAL` is a `FlinkConvention("STREAM_PHYSICAL", classOf[StreamPhysicalRel])`; `LOGICAL` is a plain `Convention.Impl("LOGICAL", classOf[FlinkLogicalRel])`. | `PL/plan/nodes/FlinkConventions.scala:50-54` |
| 5.1.3 | `FlinkConvention.useAbstractConvertersForConversion` returns true when both trait sets contain the same physical convention (STREAM_PHYSICAL or BATCH_PHYSICAL) and the source does not satisfy the target — this lets the Volcano planner insert an `AbstractConverter` for a trait change inside the physical convention. | `PL/plan/nodes/FlinkConventions.scala:27-48` |
| 5.1.4 | Each operator rule is a `ConverterRule` from a `FlinkLogicalXxx` node with trait `LOGICAL` to a `StreamPhysicalXxx` node with trait `STREAM_PHYSICAL`; example `StreamPhysicalCalcRule`: no Python and no async call in the program. | `PL/plan/rules/physical/stream/StreamPhysicalCalcRule.scala:35-60` |
| 5.1.5 | Operator rules state the distribution their input needs and ask for it with `RelOptRule.convert(input, requiredTraitSet)`; they do not create an Exchange themselves. Aggregate: hash on the group set, or SINGLETON without grouping. | `StreamPhysicalGroupAggregateRule.scala:55-78` (`:57-61`, `:67`) |
| 5.1.6 | Rank: `matches` only excludes a rank that can become a deduplicate; requires hash distribution on the partition keys (or SINGLETON); creates `StreamPhysicalRank` with `RankProcessStrategy.UNDEFINED_STRATEGY`. | `StreamPhysicalRankRule.scala:35-77` |
| 5.1.7 | Exchanges are created by `FlinkExpandConversionRule` (`FlinkExpandConversionRule.STREAM_INSTANCE`, second entry of `PHYSICAL_OPT_RULES`): operand `AbstractConverter` over any node; `matches` requires both sides to carry the physical convention and the child not to satisfy the target traits; `onMatch` first tries to satisfy the traits on the node itself, then lets a `BatchPhysicalRel` satisfy them by its inputs. | `FlinkStreamRuleSets.scala:420-422`, `PL/plan/rules/physical/FlinkExpandConversionRule.scala:33-55`, `:75-102` |
| 5.1.8 | `satisfyDistribution` creates `new StreamPhysicalExchange(cluster, traitSet, node, requiredDistribution)` for SINGLETON / HASH / RANGE / BROADCAST / RANDOM distributions, carrying the modify-kind and update-kind traits; `satisfyCollation` creates a `BatchPhysicalSort` for batch only. | `FlinkExpandConversionRule.scala:106-146` |
| 5.1.9 | `StreamPhysicalExchange` is a `CommonPhysicalExchange` with `requireWatermark = false`; it translates to `StreamExecExchange` with the required distribution as input property. The only other `new StreamPhysicalExchange` in the planner is the `copy` method. | `PL/plan/nodes/physical/stream/StreamPhysicalExchange.scala:29-54` |
| 5.1.10 | For an upsert source (primary key defined, no UPDATE_BEFORE) `StreamPhysicalTableSourceScanRule` wraps the scan in `StreamPhysicalChangelogNormalize` on a hash exchange of the primary key during this same Volcano program. | `PL/plan/rules/physical/stream/StreamPhysicalTableSourceScanRule.scala:67-91` |

Evidence: `case_filter_join:groups` `[9]` (two `Exchange(distribution=[hash[product]])` under the `StreamPhysicalJoin`), `case_rank:groups` `[9]` (`StreamPhysicalRank(strategy=[UndefinedStrategy]…)` over `StreamPhysicalExchange(distribution=[hash[category]])`), `case_watermark_transpose:groups` `[9]` (`StreamPhysicalChangelogNormalize(key=[category, product])` already present after the PHYSICAL program).

**[Calcite, not verified from source]**: `RelOptRule.convert` ends in `VolcanoPlanner.changeTraits`, which registers an `AbstractConverter` for the requested traits; the Volcano planner then fires `FlinkExpandConversionRule` on it. The Flink side (5.1.3, 5.1.7-5.1.8) is verified; the mechanism inside Calcite is inferred.

### 5.2 PHYSICAL_REWRITE

| Sub-program | What it does | Anchor | Evidence |
|---|---|---|---|
| "watermark transpose" (Hep, RULE_COLLECTION, BOTTOM_UP, 2 rules) | `WatermarkAssignerChangelogNormalizeTransposeRule` moves a `StreamPhysicalWatermarkAssigner` (with an optional `StreamPhysicalCalc`) below a `StreamPhysicalChangelogNormalize` and its `StreamPhysicalExchange`; operands `WatermarkAssigner(Calc(ChangelogNormalize(Exchange(x))))` (`WITH_CALC`) and `WatermarkAssigner(ChangelogNormalize(Exchange(x)))` (`WITHOUT_CALC`); the comment in the program says the Hep program is used "to make this optimization deterministic". | `FlinkStreamProgram.scala:288-297`, `PLJ/plan/rules/physical/stream/WatermarkAssignerChangelogNormalizeTransposeRule.java:60-148`, `:387-437` | `case_watermark_transpose:groups` `[10] … .1`: before `… Exchange(hash[category]) <- WatermarkAssigner <- Calc <- ChangelogNormalize(key=[category, product]) <- Exchange(hash[category, product]) <- TableSourceScan`, after `… Exchange(hash[category]) <- Calc <- ChangelogNormalize <- Exchange(hash[category, product]) <- WatermarkAssigner <- Calc <- TableSourceScan`; `case_watermark_transpose:rules`: `WatermarkAssignerChangelogNormalizeTransposeRuleWithCalc` changes the plan alone |
| "Changelog mode inference" (`FlinkChangelogModeInferenceProgram`) | three steps: `SatisfyModifyKindSetTraitVisitor` from the root with `ModifyKindSetTrait.ALL_CHANGES` (every node gets a `ModifyKindSetTrait`, an unsupported input raises `TableException`); `SatisfyUpdateKindTraitVisitor` with the required `UpdateKindTrait` (`BEFORE_AND_AFTER` when the parent block needs UPDATE_BEFORE, otherwise tries `ONLY_UPDATE_AFTER` first and `BEFORE_AND_AFTER` second; `NONE` without updates); returns the first non-empty result or throws. It also chooses the Rank process strategy, may insert a `StreamPhysicalDropUpdateBefore` under a CDC source, may drop a `ChangelogNormalize` for managed tables, and computes the sink's `upsertMaterialize` flag. | `FlinkChangelogModeInferenceProgram.scala:43-86`, `:95-416`, `:424-892` (rank strategies `:776-796`, sink traits `:815-851`, upsert materialize `:853-891`) | `case_project:groups` `[10] … .2` (`changelogMode=[I]` on all nodes); `case_rank:groups` `[10] … .2` (`UndefinedStrategy` -> `AppendFastStrategy`, `changelogMode=[I,UA,D]`); `case_minibatch:groups` `[10] … .2` (`GroupAggregate … changelogMode=[I,UA]`); `case_minibatch:optimized_changelog` |
| "Initialization for mini-batch interval inference" (`FlinkMiniBatchIntervalTraitInitProgram`) | copies the root with `MiniBatchIntervalTrait(context.getMiniBatchInterval)` added to its trait set. | `FlinkMiniBatchIntervalTraitInitProgram.scala:24-32` | not visible in prints (trait only; see the digest caveat in section 3) |
| "mini-batch interval rules" (Hep, RULE_SEQUENCE, **TOP_DOWN**, `MiniBatchIntervalInferRule`) | operand any `StreamPhysicalRel`; reads the node's `MiniBatchIntervalTrait`, propagates the parent's interval downwards and inserts a `StreamPhysicalMiniBatchAssigner` above a source scan or a watermark assigner when mini-batch is enabled and the mode is RowTime/ProcTime; the rule documents that it only works with TOP_DOWN order. | `FlinkStreamProgram.scala:302-309`, `PL/plan/rules/physical/stream/MiniBatchIntervalInferRule.scala:33-49`, `:63-122`, `:124-146` | `case_minibatch:groups` `[10] … .4`: `MiniBatchAssigner(interval=[5000ms], mode=[ProcTime])` between `Calc` and `TableSourceScan`; `case_minibatch:rules` (`MiniBatchIntervalInferRule`) |
| "physical rewrite" (Hep, RULE_COLLECTION, BOTTOM_UP, 4 rules) | `TwoStageOptimizedAggregateRule` matches `StreamPhysicalGroupAggregate` over `StreamPhysicalExchange` over any node and requires mini-batch on, a two-phase agg phase strategy, mergeable aggregate functions and an exchange input that does not already satisfy the distribution; it creates `StreamPhysicalLocalGroupAggregate` + `Exchange` + `StreamPhysicalGlobalGroupAggregate`. The other rules are `IncrementalAggregateRule`, `TwoStageOptimizedWindowAggregateRule`, `PushCalcPastChangelogNormalizeRule`. | `FlinkStreamProgram.scala:310-317`, `PL/plan/rules/physical/stream/TwoStageOptimizedAggregateRule.scala:38-66`, `:96-145` | `case_minibatch:groups` `[10] … .5`: `GlobalGroupAggregate(groupBy=[category], select=[category, SUM(sum$0) AS total, COUNT(count1$1) AS cnt])` over `Exchange` over `LocalGroupAggregate(… Partial_SUM(sales) AS sum$0 …)`; `case_minibatch:rules` (`TwoStageOptimizedAggregateRule`) |

A first attempt at the watermark case used a window TVF (`TUMBLE(TABLE cdc_src, DESCRIPTOR(rt), …)`) over an all-kinds changelog stream: the plan had no `ChangelogNormalize` and the rule did not match (`StreamPhysicalWindowTableFunction` passes changes through). The case in the probe therefore uses a group window over an upsert stream (see 5.1.10 for where the normalize comes from).

### 5.3 After the chain

Facts 1.15-1.18: `expandIntermediateTableScan` -> `postOptimize` (`StreamNonDeterministicPhysicalPlanResolver`) -> `SameRelObjectShuttle` -> `SubplanReuser.reuseDuplicatedSubplan` -> back in `PlannerBase.translate` -> `translateToExecNodeGraph` -> `ExecNodeGraphGenerator.generate` -> `rel.translateToExecNode(isCompiled)` (`PL/plan/nodes/physical/FlinkPhysicalRel.scala:27`, `:52-65`).

---

## 6. How one Hep program and one Volcano program run

Hep rule-set program (`FlinkHepRuleSetProgram`):

| # | Fact | Anchor |
|---|---|---|
| 6.1 | `optimize(input, context)` returns the input when the rule list is empty; otherwise it builds a `HepProgramBuilder`: `addMatchOrder(matchOrder)` (default `ARBITRARY`; the stream chain sets `BOTTOM_UP` everywhere except `TOP_DOWN` for the mini-batch rule), `addMatchLimit(matchLimit)` (default `Integer.MAX_VALUE`), then the rules: `RULE_SEQUENCE` -> one `addRuleInstance` per rule (each rule instance is executed once in list order, a rule may fire many times); `RULE_COLLECTION` -> one `addRuleCollection` (rules tried in arbitrary order). | `FlinkHepRuleSetProgram.scala:42-79`, `:103-130` |
| 6.2 | It then creates `FlinkHepProgram(builder.build(), requestedRootTraits)` and delegates to it. | `FlinkHepRuleSetProgram.scala:76-78`, `FlinkHepProgram.scala:83-96` |
| 6.3 | `FlinkHepProgram.optimize`: `new HepPlanner(hepProgram, context)` (a new planner for every program); `FlinkRelMdNonCumulativeCost.THREAD_PLANNER.set(planner)`; `planner.setRoot(root)`; optional `planner.changeTraits(root, targetTraitSet.simplify)` when root traits are requested and differ; `planner.findBestExp`; the thread-local is removed in `finally`. | `FlinkHepProgram.scala:38-68` |
| 6.4 | The context passed as the Hep planner's `Context` is the `StreamOptimizeContext`, which extends Calcite's `Context`; rules reach the `TableConfig`, catalogs and the `RexFactory` through it (`ShortcutUtils.unwrapContext(call)`). | `PL/calcite/FlinkContext.scala:27-50`, `FlinkOptimizeContext.scala:24-35`, `StreamOptimizeContext.scala:25-36`, `PLJ/utils/ShortcutUtils.java` (`unwrapContext(RelOptRuleCall)`) |

Volcano program (`FlinkVolcanoProgram`):

| # | Fact | Anchor |
|---|---|---|
| 6.5 | `optimize(root, context)` returns the root when there are no rules; `requiredOutputTraits` must be set (`TableException` otherwise). | `FlinkVolcanoProgram.scala:43-51` |
| 6.6 | `targetTraits = root.getTraitSet.plusAll(requiredOutputTraits).simplify()`. | `FlinkVolcanoProgram.scala:52` |
| 6.7 | The planner is **not** created here: `root.getCluster.getPlanner.asInstanceOf[VolcanoPlanner]` — the cluster's planner, created once in `PlannerContext` with `FlinkCostFactory` and the planner's trait definitions. | `FlinkVolcanoProgram.scala:53-57`, `PLJ/delegation/PlannerContext.java:127-135` |
| 6.8 | The trait definitions registered in the stream planner: `ConventionTraitDef`, `FlinkRelDistributionTraitDef`, `MiniBatchIntervalTraitDef`, `ModifyKindSetTraitDef`, `UpdateKindTraitDef`. | `PL/delegation/StreamPlanner.scala:67-75`, `PlannerBase.scala:105-116` |
| 6.9 | `Programs.ofRules(rules)` builds Calcite's rule program; `optProgram.run(planner, root, targetTraits, ImmutableList.of(), ImmutableList.of())` runs it; `CannotPlanException`, `TableException`, `AssertionError` and wrapped `TableException` are re-thrown with the plan text and "Cannot generate a valid execution plan for the given query". | `FlinkVolcanoProgram.scala:58-89` |
| 6.10 | Both program kinds set `FlinkRelMdNonCumulativeCost.THREAD_PLANNER` for the duration of the run (the non-cumulative cost handler uses the current planner). | `FlinkVolcanoProgram.scala:61`, `:88`, `FlinkHepProgram.scala:53`, `:66` |

**[Calcite, not verified from source]**: `HepPlanner.findBestExp` applies rule instances/collections until no match or the match limit is reached; `VolcanoPlanner` keeps set-based rule matching with cost-based best-plan selection, and `Programs.ofRules` is a rule-sequence program.

Evidence that the two Volcano programs run on one planner instance: the chain runs `LOGICAL` and `PHYSICAL` on the same root's cluster in every replayed case.

---

## 7. Batch mode: the differences that matter

| # | Fact | Anchor |
|---|---|---|
| 7.1 | `FlinkBatchProgram` has 15 `addLast` calls, one conditional: 14 groups by default, 15 with join reorder. Extra groups compared with stream: `JOIN_REWRITE` (after join reorder: `JOIN_COND_EQUAL_TRANSFER_RULES` and `JOIN_NULL_FILTER_RULES`), `DYNAMIC_PARTITION_PRUNING` (`FlinkDynamicPartitionPruningProgram`) and `RUNTIME_FILTER` (`FlinkRuntimeFilterProgram`) at the end. | `PL/plan/optimize/program/FlinkBatchProgram.scala:46-300` (`:218-240`, `:293-297`) |
| 7.2 | Batch has no changelog-mode or mini-batch programs: `PHYSICAL_REWRITE` is a single Hep program (8 local-aggregate rules); `BatchOptimizeContext` is an empty marker trait; the context is created with `isBatchMode = true` and `needFinalTimeIndicatorConversion = true`. | `FlinkBatchProgram.scala:283-291`, `FlinkBatchRuleSets.scala:434-444`, `BatchOptimizeContext.scala:20-21`, `BatchCommonSubGraphBasedOptimizer.scala:91-113` |
| 7.3 | Batch trait definitions: `ConventionTraitDef`, `FlinkRelDistributionTraitDef`, `RelCollationTraitDef` (no mini-batch / modify-kind / update-kind). | `PL/delegation/BatchPlanner.scala:63-68` |
| 7.4 | Batch registers ExecNode-graph processors after optimization (deadlock breakup, optional dynamic-filtering dependency, optional multiple-input creation, forward hash exchange); stream registers none. | `PL/delegation/BatchPlanner.scala:72-85`, `StreamPlanner.scala:79` |
| 7.5 | Differences inside the shared groups: `EXPAND_PLAN_RULES` has only the two lookup-join variants; `DECORRELATE` is the bare `FlinkDecorrelateProgram` (no `PRE_DECORRELATION_RULES`); `DEFAULT_REWRITE_RULES` uses `BatchLogicalWindowAggregateRule` and `WindowGroupReorderRule` instead of the stream window rules; `JOIN_PREDICATE_REWRITE_RULES` also contains `JoinDeriveNullFilterRule`; `PREDICATE_PUSHDOWN` ends with `FlinkRecomputeStatisticsProgram`. | `FlinkBatchRuleSets.scala:49-57`, `:93-125`, `:141-149`, `FlinkBatchProgram.scala:115-116`, `:188` |
| 7.6 | The rank rules sit in the LOGICAL Volcano program for batch (`FlinkLogicalRankRule.CONSTANT_RANGE_INSTANCE`, `CalcRankTransposeRule`, `ConstantRankNumberColumnRemoveRule` in `LOGICAL_RULES`), while stream keeps them in `LOGICAL_REWRITE`; batch `LOGICAL_OPT_RULES` additionally contains `LIMIT_RULES`. | `FlinkBatchRuleSets.scala:80-83`, `:281-287`, `:334-343`; `FlinkStreamRuleSets.scala:344-349` |
| 7.7 | `LOGICAL_REWRITE` is one Hep program in batch (no event-time temporal join rules, no watermark push-down rules); the LOGICAL Volcano program requires `FlinkConventions.LOGICAL`, the PHYSICAL one `FlinkConventions.BATCH_PHYSICAL`. | `FlinkBatchProgram.scala:252-281`, `FlinkBatchRuleSets.scala:345-373` |
| 7.8 | Batch physical rules: both `BatchPhysicalHashAggRule` and `BatchPhysicalSortAggRule` are registered (the planner picks one aggregate implementation), plus hash / sort-merge / nested-loop / single-row joins and `BatchPhysicalDistributionRule`. | `FlinkBatchRuleSets.scala:375-432` |
| 7.9 | `FlinkConvention.useAbstractConvertersForConversion` covers `BATCH_PHYSICAL` in its else branch; `satisfyCollation` inserts a `BatchPhysicalSort` for batch only. | `PL/plan/nodes/FlinkConventions.scala:41-46`, `FlinkExpandConversionRule.scala:148-164` |
| 7.10 | `BatchPlanner.explain` rejects `PLAN_ADVICE` and prints the optimized plan with `EXPPLAN_ATTRIBUTES` (stream uses `DIGEST_ATTRIBUTES`). | `PL/delegation/BatchPlanner.scala:102-138`, `StreamPlanner.scala:116-144` |

The batch group count (14/15) is counted from the source; batch mode was not run in the probe.

---

## 8. Classes, members and relationships for the class diagrams

### 8.1 Optimizer side

| Class | Kind | Members to show | Anchor |
|---|---|---|---|
| `Optimizer` | trait | `optimize(roots: Seq[RelNode]): Seq[RelNode]` | `Optimizer.scala:26-37` |
| `CommonSubGraphBasedOptimizer` | abstract class, **implements** `Optimizer` | `NEXT_ID`, `createUniqueIntermediateRelTableName`, `optimize`, `postOptimize` (overridable, default identity), `doOptimize` (abstract), `wrapIntermediateRelTableToTableScan`, `expandIntermediateTableScan` (private) | `CommonSubGraphBasedOptimizer.scala:58-161` |
| `StreamCommonSubGraphBasedOptimizer` | class, **extends** `CommonSubGraphBasedOptimizer` | constructor `(planner: StreamPlanner)`; `optimizeSinkBlocks`, `doOptimize`, `optimizeBlock`, `optimizeTree`, `propagateUpdateKindAndMiniBatchInterval`, `resetIntermediateResult`, `createIntermediateRelTable`, `postOptimize` | `StreamCommonSubGraphBasedOptimizer.scala:47-343` |
| `BatchCommonSubGraphBasedOptimizer` | class, **extends** `CommonSubGraphBasedOptimizer` | constructor `(planner: BatchPlanner)`; `doOptimize`, `optimizeBlock`, `optimizeTree` | `BatchCommonSubGraphBasedOptimizer.scala:37-116` |
| `RelNodeBlock` | class | `outputNode` (ctor), `childBlocks`, `newOutputNode`, `outputTableName`, `optimizedPlan`, `updateBeforeRequired`, `miniBatchInterval`; `addChild`, `children`, `set/getNewOutputNode`, `set/getOutputTableName`, `set/getOptimizedPlan`, `setUpdateBeforeRequired`, `isUpdateBeforeRequired`, `set/getMiniBatchInterval`, `getChildBlock`, `getPlan` | `RelNodeBlock.scala:93-176` |
| `RelNodeWrapper` | class (helper of the builder) | `parentNodes`, `blockOutputNodes`, `visitedParentNodes`; `addParentNode`, `addVisitedParentNode`, `addBlockOutputNode`, `allParentNodesVisited`, `hasMultipleBlockOutputNodes`, `getBlockOutputNode` | `RelNodeBlock.scala:179-223` |
| `RelNodeBlockPlanBuilder` | class (private ctor) + companion object (static `buildRelNodeBlockPlan`, `reuseRelNodes`, the two options) | `node2Wrapper`, `node2Block`, `isUnionAllAsBreakPointEnabled`; `buildRelNodeBlockPlan`, `buildRelNodeWrappers`, `buildBlockPlan`, `buildBlock`, `isValidBreakPoint`, `buildBlockOutputNodes` | `RelNodeBlock.scala:226-351`, `:353-427` |
| `IntermediateRelTable` | class used as the hand-off between blocks | created with the optimized tree, the modify kind set, `isUpdateBeforeRequired`, upsert keys and a statistic | `StreamCommonSubGraphBasedOptimizer.scala:298-321`, `CommonSubGraphBasedOptimizer.scala:126-132` |
| `QueryHintsResolver`, `ClearQueryBlockAliasResolver`, `SameRelObjectShuttle`, `ExpandTableScanShuttle`, `SubplanReuser`, `StreamNonDeterministicPhysicalPlanResolver` | collaborators called by `optimize` / the block builder | `resolve`, `reuseDuplicatedSubplan`, `resolvePhysicalPlan` | `CommonSubGraphBasedOptimizer.scala:80-108`, `RelNodeBlock.scala:392-394` |

Relationships (proof): `StreamCommonSubGraphBasedOptimizer` depends on `StreamPlanner` (constructor parameter, `:47`) and **creates** `FlinkChainedProgram`/`StreamOptimizeContext` in `optimizeTree` (`:186-219`); it **depends on** `RelNodeBlockPlanBuilder` (`:109`), `IntermediateRelTable` (`:314-320`), `FlinkRelMetadataQuery` (`:304-307`).

### 8.2 Program side

| Class | Kind | Members to show | Anchor |
|---|---|---|---|
| `FlinkOptimizeProgram[OC]` | trait | `optimize(root: RelNode, context: OC): RelNode` | `FlinkOptimizeProgram.scala:29-33` |
| `FlinkChainedProgram[OC]` | class, **implements** `FlinkOptimizeProgram[OC]`, `Logging` | `programNames: ArrayList[String]`, `programMap: HashMap[String, FlinkOptimizeProgram[OC]]`; `optimize`, `get`, `getFlinkRuleSetProgram`, `addLast`, `addFirst`, `addBefore`, `remove`, `getProgramNames` | `FlinkChainedProgram.scala:43-163` |
| `FlinkGroupProgram[OC]` | class, **implements** `FlinkOptimizeProgram[OC]`, `Logging` | `programs: ArrayList[(FlinkOptimizeProgram[OC], String)]`, `iterations = 1`; `optimize`, `addProgram`, `setIterations` | `FlinkGroupProgram.scala:38-82` |
| `FlinkGroupProgramBuilder[OC]` | builder, **creates** `FlinkGroupProgram` | `addProgram`, `setIterations`, `build`; object `newBuilder` | `FlinkGroupProgram.scala:84-105` |
| `FlinkRuleSetProgram[OC]` | abstract class, **extends** `FlinkOptimizeProgram[OC]` | `rules: List[RelOptRule]`; `add`, `remove`, `replaceAll`, `contains` | `FlinkRuleSetProgram.scala:33-67` |
| `FlinkHepRuleSetProgram[OC]` | class, **extends** `FlinkRuleSetProgram[OC]` | `matchOrder`, `matchLimit`, `executionType`, `requestedRootTraits`; `optimize`, `setHepMatchOrder`, `setMatchLimit`, `setHepRulesExecutionType`, `setRequestedRootTraits` | `FlinkHepRuleSetProgram.scala:42-101` |
| `HEP_RULES_EXECUTION_TYPE` | Scala enumeration | `RULE_SEQUENCE`, `RULE_COLLECTION` | `FlinkHepRuleSetProgram.scala:103-130` |
| `FlinkHepRuleSetProgramBuilder[OC]` | builder, **creates** `FlinkHepRuleSetProgram` | `setHepRulesExecutionType`, `setHepMatchOrder`, `setMatchLimit`, `add`, `setRequestedRootTraits`, `build` | `FlinkHepRuleSetProgram.scala:132-171` |
| `FlinkHepProgram[OC]` | class, **extends** `FlinkOptimizeProgram[OC]` | `hepProgram: Option[HepProgram]`, `requestedRootTraits`; `optimize`, `setHepProgram`, `setRequestedRootTraits`; object `apply` | `FlinkHepProgram.scala:38-96` |
| `FlinkVolcanoProgram[OC]` | class, **extends** `FlinkRuleSetProgram[OC]` | `requiredOutputTraits: Option[Array[RelTrait]]`; `optimize`, `setRequiredOutputTraits` | `FlinkVolcanoProgram.scala:38-98` |
| `FlinkVolcanoProgramBuilder[OC]` | builder, **creates** `FlinkVolcanoProgram` | `add`, `setRequiredOutputTraits`, `build` | `FlinkVolcanoProgram.scala:100-121` |
| `FlinkDecorrelateProgram[OC]`, `FlinkRelTimeIndicatorProgram[OC]` | custom programs, **implement** `FlinkOptimizeProgram[OC]` | `optimize` | `FlinkDecorrelateProgram.scala:38-44`, `FlinkRelTimeIndicatorProgram.scala:31-37` |
| `FlinkChangelogModeInferenceProgram`, `FlinkMiniBatchIntervalTraitInitProgram` | custom programs, **implement** `FlinkOptimizeProgram[StreamOptimizeContext]` | `optimize`; inner visitors `SatisfyModifyKindSetTraitVisitor`, `SatisfyUpdateKindTraitVisitor` | `FlinkChangelogModeInferenceProgram.scala:43-45`, `:95`, `:424`, `FlinkMiniBatchIntervalTraitInitProgram.scala:25-32` |
| `FlinkStreamProgram` (object), `FlinkBatchProgram` (object) | factories | name constants; `buildProgram(tableConfig)` | `FlinkStreamProgram.scala:29-323`, `FlinkBatchProgram.scala:28-301` |
| `FlinkStreamRuleSets`, `FlinkBatchRuleSets` (objects) | rule-set catalogs | the `RuleSet` vals used by the programs | `FlinkStreamRuleSets.scala:32-508`, `FlinkBatchRuleSets.scala:32-445` |
| `FlinkOptimizeContext`, `StreamOptimizeContext`, `BatchOptimizeContext` | traits: `FlinkOptimizeContext` **extends** `FlinkContext`; `StreamOptimizeContext` and `BatchOptimizeContext` **extend** `FlinkOptimizeContext` | `getFlinkRelBuilder`, `needFinalTimeIndicatorConversion`; `isUpdateBeforeRequired`, `getMiniBatchInterval` | `FlinkOptimizeContext.scala:24-35`, `StreamOptimizeContext.scala:25-36`, `BatchOptimizeContext.scala:21` |
| `FlinkContext` | trait, **extends** Calcite `Context` | `isBatchMode`, `getClassLoader`, `getTableConfig`, `getFunctionCatalog`, `getCatalogManager`, `getModuleManager`, `getRexFactory`, `unwrap` | `PL/calcite/FlinkContext.scala:27-50` |

Relationships (proof):

- `FlinkChainedProgram` **contains** 0..* `FlinkOptimizeProgram` keyed by name — `FlinkChainedProgram.scala:48-50`, `:93-104`.
- `FlinkGroupProgram` **contains** 0..* `FlinkOptimizeProgram` with a description, repeated `iterations` times — `FlinkGroupProgram.scala:41`, `:44`, `:46-70`.
- `FlinkRuleSetProgram` **contains** 0..* `RelOptRule` — `FlinkRuleSetProgram.scala:36`.
- `FlinkHepRuleSetProgram.optimize` **creates** a `FlinkHepProgram` — `FlinkHepRuleSetProgram.scala:77`.
- `FlinkHepProgram.optimize` **creates** Calcite's `HepPlanner(hepProgram, context)` — `FlinkHepProgram.scala:52`.
- `FlinkVolcanoProgram.optimize` **uses** the cluster's `VolcanoPlanner` and Calcite's `Programs.ofRules` — `FlinkVolcanoProgram.scala:57-58`.
- `FlinkStreamProgram.buildProgram` **creates** `FlinkChainedProgram`, `FlinkGroupProgram`s, `FlinkHepRuleSetProgram`s, `FlinkVolcanoProgram`s and the custom programs, and **depends on** `FlinkStreamRuleSets` and `FlinkConventions` — `FlinkStreamProgram.scala:44-321` (e.g. `:45`, `:50-58`, `:246-249`, `:298-301`).
- Custom programs **depend on** the context: `FlinkRelTimeIndicatorProgram` uses `context.getFlinkRelBuilder.getRexBuilder` and `needFinalTimeIndicatorConversion` (`FlinkRelTimeIndicatorProgram.scala:34-35`); `FlinkMiniBatchIntervalTraitInitProgram` uses `context.getMiniBatchInterval` (`FlinkMiniBatchIntervalTraitInitProgram.scala:28-30`); `FlinkChangelogModeInferenceProgram` uses `context.isUpdateBeforeRequired` and `context.getCatalogManager` (`FlinkChangelogModeInferenceProgram.scala:60`, `:660`).

### 8.3 Planner side and conventions

| Class | Kind | Members to show | Anchor |
|---|---|---|---|
| `PlannerBase` | abstract class, **extends** `Planner` | `plannerContext`, `createRelBuilder`, `getTraitDefs` (abstract), `getOptimizer` (abstract), `translate`, `translateToRel`, `optimize` (two overloads), `translateToExecNodeGraph`, `getExecNodeGraphProcessors` (abstract), `translateToPlan` (abstract), `getExplainGraphs` | `PlannerBase.scala:88-96`, `:105-131`, `:170-183`, `:187`, `:319-330`, `:337-371`, `:505-546` |
| `StreamPlanner` | class, **extends** `PlannerBase` (`isStreamingMode = true`) | `getTraitDefs`, `getOptimizer`, `getExecNodeGraphProcessors`, `translateToPlan`, `explain`, `createDummyPlanner` | `StreamPlanner.scala:51-170` |
| `BatchPlanner` | class, **extends** `PlannerBase` (`isStreamingMode = false`) | `getTraitDefs`, `getOptimizer`, `getExecNodeGraphProcessors`, `translateToPlan`, `explain` | `BatchPlanner.scala:47-164` |
| `PlannerContext` | class **created by** `PlannerBase` | creates the `VolcanoPlanner` (`FlinkCostFactory`, trait definitions) and the `RelOptCluster` | `PlannerBase.scala:105-116`, `PlannerContext.java:98-136` |
| `FlinkConventions` (object) / `FlinkConvention` | constants / class **extends** `Convention.Impl` | `LOGICAL`, `STREAM_PHYSICAL`, `BATCH_PHYSICAL`; `useAbstractConvertersForConversion` | `FlinkConventions.scala:30-54` |
| `FlinkLogicalRel`, `FlinkPhysicalRel`, `StreamPhysicalRel` | traits: `StreamPhysicalRel` **extends** `FlinkPhysicalRel`; `FlinkLogicalRel` **extends** `FlinkRelNode` | `requireWatermark` (`StreamPhysicalRel`), `translateToExecNode` (`FlinkPhysicalRel`) | `FlinkLogicalRel.scala:23`, `FlinkPhysicalRel.scala:27`, `:52-65`, `StreamPhysicalRel.scala:23-27` |
| `ExecNodeGraphGenerator` | class **used by** `translateToExecNodeGraph` | `generate(relNodes, isCompiled)` | `PlannerBase.scala:350-352`, `ExecNodeGraphGenerator.java:51-82` |

Relationships (proof): `StreamPlanner.getOptimizer` **creates** `new StreamCommonSubGraphBasedOptimizer(this)` (`StreamPlanner.scala:77`); `PlannerBase.optimize` **calls** `getOptimizer.optimize(relNodes)` (`PlannerBase.scala:320`, `:327`); the optimizer **calls back** into the planner for `getTableConfig`, `functionCatalog`, `catalogManager`, `moduleManager`, `createRelBuilder` (`StreamCommonSubGraphBasedOptimizer.scala:107`, `:200-210`).

---

## 9. Messages for the sequence diagrams

### 9.1 Logical phase (stream, one sink)

1. `TableEnvironmentImpl` -> `PlannerBase.translate(modifyOperations)` (`TableEnvironmentImpl.java:1295-1296`, `PlannerBase.scala:170`).
2. `PlannerBase` -> itself: `translateToRel(modifyOperation)` for each operation -> `LogicalSink` root (`PlannerBase.scala:177`, `:187`).
3. `PlannerBase` -> `Optimizer.optimize(roots)` (`PlannerBase.scala:178`, `:319-323`).
4. `CommonSubGraphBasedOptimizer` -> `QueryHintsResolver.resolve(roots)` (`CommonSubGraphBasedOptimizer.scala:80-81`).
5. `CommonSubGraphBasedOptimizer` -> `ClearQueryBlockAliasResolver.resolve(roots)` (`:84-85`).
6. `CommonSubGraphBasedOptimizer` -> `StreamCommonSubGraphBasedOptimizer.doOptimize(roots)` (`:87`, `:106`).
7. `doOptimize` -> `RelNodeBlockPlanBuilder.buildRelNodeBlockPlan(roots, tableConfig)` -> sink blocks (`:109`, `RelNodeBlock.scala:387-404`).
8. `doOptimize` -> `optimizeSinkBlocks(tableConfig, sinkBlocks)`: per block `setUpdateBeforeRequired(false)`, `setMiniBatchInterval(...)` (`:54-72`); single block -> `optimizeTree(block.getPlan, …, isSinkBlock = true)` (`:74-86`).
9. `optimizeTree` -> `FlinkStreamProgram.buildProgram(tableConfig)` -> `FlinkChainedProgram` (or the user program from `CalciteConfig`) (`:186-190`).
10. `optimizeTree` -> `new StreamOptimizeContext { … }` (`:196-219`).
11. `optimizeTree` -> `FlinkChainedProgram.optimize(root, context)` (`:194`).
12. `FlinkChainedProgram.optimize` -> for each program in order `program.optimize(input, context)` (`FlinkChainedProgram.scala:53-70`): `subquery_rewrite`, `temporal_join_rewrite`, `decorrelate`, `default_rewrite`, `predicate_pushdown`, [`join_reorder`], `project_rewrite`, `logical`, `logical_rewrite`, `time_indicator` (`FlinkStreamProgram.scala:47-273`); a `FlinkGroupProgram` runs its sub-programs `iterations` times (`FlinkGroupProgram.scala:46-70`).
13. `optimizeSinkBlocks` -> `block.setOptimizedPlan(optimizedTree)` (`StreamCommonSubGraphBasedOptimizer.scala:84`).
14. `CommonSubGraphBasedOptimizer.optimize` -> `expandIntermediateTableScan` (`CommonSubGraphBasedOptimizer.scala:94`), `postOptimize` (`:96`), `SameRelObjectShuttle` (`:100-101`), `SubplanReuser.reuseDuplicatedSubplan` (`:104-108`).
15. `Optimizer` --> `PlannerBase`: optimized roots (`PlannerBase.scala:320`).
16. `PlannerBase` -> `translateToExecNodeGraph(optimizedRelNodes, isCompiled = false)` -> `ExecNodeGraphGenerator.generate` (`PlannerBase.scala:179`, `:337-358`).

### 9.2 Physical phase (continuation of 12)

1. `FlinkChainedProgram.optimize` -> `FlinkVolcanoProgram.optimize(root, context)` (PHYSICAL) (`FlinkStreamProgram.scala:275-282`).
2. `FlinkVolcanoProgram` -> root cluster: `getPlanner` (the `VolcanoPlanner`) (`FlinkVolcanoProgram.scala:57`).
3. `FlinkVolcanoProgram` -> `Programs.ofRules(PHYSICAL_OPT_RULES).run(planner, root, STREAM_PHYSICAL traits)` (`:52`, `:58`, `:62`).
4. Inside the planner: operator conversion rules (`StreamPhysicalXxxRule`) ask for the input distribution with `RelOptRule.convert(input, requiredTraitSet)` (`StreamPhysicalGroupAggregateRule.scala:55-67`); `FlinkExpandConversionRule` turns the resulting `AbstractConverter` into a `StreamPhysicalExchange` (`FlinkExpandConversionRule.scala:33-55`, `:110-146`).
5. `FlinkChainedProgram.optimize` -> `FlinkGroupProgram.optimize` (PHYSICAL_REWRITE): sub-programs in order: "watermark transpose" (Hep), "Changelog mode inference", "Initialization for mini-batch interval inference", "mini-batch interval rules" (Hep TOP_DOWN), "physical rewrite" (Hep) (`FlinkStreamProgram.scala:284-319`).
6. `FlinkChangelogModeInferenceProgram.optimize`: `SatisfyModifyKindSetTraitVisitor.visit(root, ALL_CHANGES, "ROOT")`, then `SatisfyUpdateKindTraitVisitor.visit(root, requiredUpdateKind)` (`FlinkChangelogModeInferenceProgram.scala:45-86`).
7. `MiniBatchIntervalInferRule.onMatch`: propagate the interval to the inputs, insert `StreamPhysicalMiniBatchAssigner` above a scan (`MiniBatchIntervalInferRule.scala:63-122`).
8. `TwoStageOptimizedAggregateRule.onMatch`: `LocalGroupAggregate` + `Exchange` + `GlobalGroupAggregate` (`TwoStageOptimizedAggregateRule.scala:96-145`).
9. Back in `CommonSubGraphBasedOptimizer.optimize`: steps 14-16 of 9.1.

### 9.3 One Hep program (for example `default_rewrite`)

1. `FlinkChainedProgram.optimize` -> `FlinkHepRuleSetProgram.optimize(input, context)` (`FlinkChainedProgram.scala:59`).
2. `FlinkHepRuleSetProgram` -> `HepProgramBuilder`: `addMatchOrder(BOTTOM_UP)`, `addMatchLimit(MAX_VALUE)`, one `addRuleInstance(rule)` per rule (RULE_SEQUENCE) or `addRuleCollection(rules)` (RULE_COLLECTION) (`FlinkHepRuleSetProgram.scala:64-74`).
3. `FlinkHepRuleSetProgram` -> `FlinkHepProgram.apply(builder.build(), requestedRootTraits)` (`:77`).
4. `FlinkHepRuleSetProgram` -> `FlinkHepProgram.optimize(input, context)` (`:78`).
5. `FlinkHepProgram` -> `new HepPlanner(hepProgram, context)` (`FlinkHepProgram.scala:52`).
6. `FlinkHepProgram` -> `FlinkRelMdNonCumulativeCost.THREAD_PLANNER.set(planner)` (`:53`).
7. `FlinkHepProgram` -> `HepPlanner.setRoot(root)` (`:55`); optional `changeTraits(root, targetTraitSet.simplify)` (`:57-62`).
8. `FlinkHepProgram` -> `HepPlanner.findBestExp()` -> rewritten root (`:64`) **[Calcite, not verified from source]**.
9. `FlinkHepProgram` -> `THREAD_PLANNER.remove()` (`:66`); result returned to the chain.

### 9.4 One Volcano program (for example `logical`)

1. `FlinkChainedProgram.optimize` -> `FlinkVolcanoProgram.optimize(root, context)` (`FlinkChainedProgram.scala:59`).
2. `FlinkVolcanoProgram`: `targetTraits = root.getTraitSet.plusAll([LOGICAL]).simplify()` (`FlinkVolcanoProgram.scala:52`).
3. `FlinkVolcanoProgram` -> root cluster: `getPlanner` as `VolcanoPlanner` (`:57`).
4. `FlinkVolcanoProgram` -> `Programs.ofRules(rules)` (`:58`).
5. `FlinkVolcanoProgram` -> `THREAD_PLANNER.set(planner)` (`:61`).
6. `FlinkVolcanoProgram` -> `optProgram.run(planner, root, targetTraits, [], [])` (`:62`) — inside, converter rules such as `FlinkLogicalCalc.CONVERTER` fire (`FlinkLogicalCalc.scala:53-68`) **[Calcite, not verified from source]**.
7. `FlinkVolcanoProgram` -> on failure wrap into `TableException("Cannot generate a valid execution plan …")` (`:63-86`).
8. `FlinkVolcanoProgram` -> `THREAD_PLANNER.remove()` (`:88`); best root returned to the chain.

---

## 10. Probe: cases and sections (for the page builder)

File: `demo-out/demo-output.txt`, format `#### BEGIN <case>` / `---- <section>` / `#### END <case>` (parses with the skill's `pagebuild.load_demo`).

| case | sections | shows |
|---|---|---|
| `case_filter_agg` | `sql`, `ast`, `optimized`, `optimized_rel`, `groups`, `replay_check`, `rules` | HAVING split by `FilterAggregateTransposeRule`; exchange; `changelogMode=[I,UA]` on the aggregate |
| `case_project` | same as above | filter past project, two Projects merged, unused columns dropped; `changelogMode` inference step |
| `case_filter_join` | same as above | filters pushed into both join inputs; projection pushed into join inputs; two exchanges |
| `case_subquery` | same as above | `IN (SELECT …)` -> `LogicalJoin(joinType=[semi])` by `FlinkSubQueryRemoveRule:Filter`; final `LeftSemiJoin` |
| `case_rank` | same as above + `optimized_changelog` | `LogicalWindow` -> `FlinkLogicalOverAggregate` -> `FlinkLogicalRank` -> `StreamPhysicalRank`; strategy chosen during changelog inference |
| `case_minibatch` | same as above + `optimized_changelog` | `MiniBatchAssigner`, `LocalGroupAggregate`/`GlobalGroupAggregate` |
| `case_join_reorder_off` | `sql`, `ast`, `optimized`, `optimized_rel`, `groups`, `replay_check`, `rules`, `program_chain` | 11 program groups; join order `(big ⋈ mid) ⋈ small` |
| `case_join_reorder_on` | same as above | 12 program groups; `MultiJoin`; join order `(mid ⋈ small) ⋈ big` |
| `case_blocks` | `sql`, `roots`, `blocks`, `blocks_digest`, `optimized`, `shared_nodes`, `optimized_digest` | block plan with and without digest-based reuse; sub-plan sharing after optimization |
| `case_watermark_transpose` | same as `case_filter_agg` + `optimized_changelog` | `ChangelogNormalize` for an upsert source; `WatermarkAssigner` moved below it by the watermark transpose rule |

`groups` = plan after every program (sub-programs inside groups; only steps whose digest changed are printed with their plan); `rules` = rules of selected Hep programs that change the plan when applied alone; `replay_check` = `true` for all nine replayed cases.

---

## 11. Surprises, differences from the stage-4 page of `flink-sql-pipeline`, open points

- `FlinkConventions.scala` lives in `plan/nodes/`, not in `plan/trait/` (`plan/trait/` holds `FlinkRelDistribution`, `MiniBatchInterval*`, `ModifyKindSet*`, `UpdateKind*`).
- Confirmed from the trusted list: 11 program groups (12 with join reorder), three program kinds, `Optimizer` trait, `CommonSubGraphBasedOptimizer` abstract class.
- "Multiple sinks share a sub-plan that is optimized once" holds only when the trees share `RelNode` objects or the digest option is on. For two sinks built from the same `Table` object the default block plan has no child block (`case_blocks:blocks`); the shared plan seen in EXPLAIN comes from `SubplanReuser` after optimization (`case_blocks:optimized`).
- The stage-4 text lists "sub-query, decorrelation, predicate push-down, project rewrite, LOGICAL Volcano, logical rewrite" but the chain also contains `temporal_join_rewrite` (group 1) and `time_indicator` (between `logical_rewrite` and `physical`).
- Exchanges are not created by the operator rules: the rules only request a distribution; `FlinkExpandConversionRule` creates the `StreamPhysicalExchange` (section 5.1).
- "Watermark transpose" in `PHYSICAL_REWRITE` only moves a `WatermarkAssigner` past a `ChangelogNormalize`/`Exchange`; pushing the watermark into the source happens in `LOGICAL_REWRITE`.
- `ChangelogNormalize` for an upsert source is inserted by `StreamPhysicalTableSourceScanRule` in the PHYSICAL Volcano program, not by the changelog-mode inference; the inference sets the changelog traits and picks the Rank strategy (`UndefinedStrategy` -> `AppendFastStrategy`).
- The `ChangelogNormalize` in the delivered watermark case comes from the source being upsert-only (5.1.10), not from the window aggregate: the source is wrapped during the PHYSICAL Volcano program.
- Join reorder changes the order even when all three sources have the same statistics: with `bushy-join-reorder-threshold` 12 the bushy rule is used, and the result carries an extra Project that restores the column order.
- The "predicate rewrite" sub-group runs its two Hep programs five times; in all probe cases only the first iteration changes the plan.
- `table.exec.mini-batch.size` defaults to -1 and planning fails with "must be > 0" when mini-batch is enabled without setting it.

Observations from an earlier probe variant (not reproducible from the delivered output; listed only as hints, re-run before quoting):

- With a `SOURCE_WATERMARK()` strategy the watermark was pushed into the scan (`TableSourceScan(…, watermark=[SOURCE_WATERMARK()])`, no `WatermarkAssigner` node), so the transpose rule had nothing to match.
- A window TVF (`TUMBLE(TABLE …, DESCRIPTOR(rt), …)`) over an all-kinds changelog stream produced no `ChangelogNormalize` (the window table function passes changes through), and a group window aggregate over such a stream showed `changelogMode=[I,UB,UA,D]` on its input and `changelogMode=[I]` on itself without a normalize.

Not verified:

- Calcite internals (`HepPlanner`, `VolcanoPlanner`, `Programs`, `RelOptRule.convert`, `AbstractConverter` creation): no Calcite source in the repo.
- Batch mode at runtime (the 14/15 group count is counted from source); batch-specific rules were only read, not exercised.
- The three-pass multi-block optimization with a real child block inside the optimizer (only the block-plan builder and the final result were observed).
- The effect of `time_indicator` and of the mini-batch trait-init sub-program (neither changes a printed plan or a digest in the probe cases).
- Rules marked "not exercised"/"not isolated" in section 4.
