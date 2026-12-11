/* Stage tabs: shows the artifact of one pipeline stage for the sample job.
 * The data comes from demo-out/demo-output.txt (printed by verify/PipelineProbe.java). */
(function () {
  'use strict';
  var el = document.getElementById('data-probe');
  if (!el) { return; }
  var sections = JSON.parse(el.textContent);
  var LABELS = {
    stage1: '1 SQL → AST', stage2: '2 AST → Operation', stage3: '3 Operation → RelNodes',
    stage4: '4 RelNodes → OptimizedRelNodes', stage5: '5 → ExecNodeGraph', stage6: '6 → Transformations',
    stage7: '7 → StreamGraph', stage8: '8 → JobGraph'
  };
  var NOTES = {
    stage1: 'SqlNode 树只保留语法结构：表名、列名、函数调用和字面量，没有类型，也没有检查表是否存在。',
    stage2: 'Operation 中保存了目标表和子查询；子查询的 calciteTree 就是已经生成好的 RelNode。',
    stage3: '在第 2 阶段的 RelNode 上面接了一个 LogicalSink 节点。',
    stage4: '节点全部换成 StreamPhysical*，中间多了一个按 category 哈希分区的 Exchange。',
    stage5: '每个物理节点对应一个 ExecNode，描述信息与物理计划基本一致。',
    stage6: '从 sink 出发递归生成 Transformation；并行度 -1 表示沿用环境配置。',
    stage7: '每个带算子的 Transformation 对应一个 StreamNode，Exchange 只改变了边上的分区器。',
    stage8: '可以链化的算子合并进同一个 JobVertex，每个 JobVertex 保存链内各算子的 StreamConfig。'
  };
  document.querySelectorAll('.stage-tabs').forEach(function (box) {
    var tabs = document.createElement('div');
    tabs.className = 'tabs';
    var pre = document.createElement('pre');
    pre.className = 'probe';
    var code = document.createElement('code');
    pre.appendChild(code);
    var note = document.createElement('p');
    note.className = 'stage-note';
    function show(name) {
      code.textContent = sections[name] || '';
      note.textContent = NOTES[name] || '';
      tabs.querySelectorAll('button').forEach(function (b) {
        b.className = b.getAttribute('data-stage') === name ? 'active' : '';
      });
    }
    Object.keys(LABELS).forEach(function (name) {
      var b = document.createElement('button');
      b.type = 'button';
      b.setAttribute('data-stage', name);
      b.textContent = LABELS[name];
      b.onclick = function () { show(name); };
      tabs.appendChild(b);
    });
    box.appendChild(tabs);
    box.appendChild(pre);
    box.appendChild(note);
    show('stage1');
  });
})();
