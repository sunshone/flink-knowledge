/* Interactive walkthrough of the rank functions.
 * The step data comes from demo-out/walkthrough.json, which tools/simulate.py produces
 * with a line-by-line port of the Flink sources and which is checked against the real
 * Flink output (tools/verify via verify/run.sh). */
(function () {
  'use strict';

  var el = document.getElementById('data-walkthrough');
  var DATA = el ? JSON.parse(el.textContent) : {};
  var KIND = {'+I': 'k-i', '-U': 'k-ub', '+U': 'k-ua', '-D': 'k-d'};
  var MODE = {
    append: 'AppendOnlyTopNFunction：MapState data-state-with-append',
    updatable: 'UpdatableTopNFunction：rowKeyMap 与 data-state-with-update',
    retract: 'RetractableTopNFunction：sorted-map 与 data-state',
    top1: 'FastTop1Function：堆内 kvCache（checkpoint 或淘汰时写回 Top1-Rank-State）',
    firstn: 'AppendOnlyFirstNFunction：counterState'
  };

  function esc(s) {
    return String(s).replace(/[&<>"]/g, function (c) {
      return {'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;'}[c];
    });
  }

  function badge(kind) {
    return '<span class="flag ' + (KIND[kind] || '') + '">' + esc(kind) + '</span>';
  }

  function line(m) {
    return badge(m[0]) + ' ' + esc(m[1].join(', '));
  }

  function modeOf(c) {
    var s = c.steps[0].state[0];
    if (!s) { return 'none'; }
    if ('buffer' in s) {
      return (s.dataState.length && typeof s.dataState[0][1] === 'number') ? 'updatable' : 'append';
    }
    if ('sortedMap' in s) { return 'retract'; }
    if ('row' in s) { return 'top1'; }
    return 'firstn';
  }

  function table(head, rows, rowClass) {
    if (!rows.length) { return '<p class="empty">（空）</p>'; }
    return '<table><thead><tr>' + head.map(function (h) { return '<th>' + h + '</th>'; }).join('') +
      '</tr></thead><tbody>' + rows.map(function (r, i) {
        var cls = rowClass && rowClass(i) ? ' class="evicted"' : '';
        return '<tr' + cls + '>' + r.map(function (cell) { return '<td>' + cell + '</td>'; }).join('') + '</tr>';
      }).join('') + '</tbody></table>';
  }

  function stateHtml(mode, s, rankEnd) {
    if (!s) { return '<p class="empty">（该分区还没有状态）</p>'; }
    if (mode === 'append' || mode === 'updatable') {
      // The with-row-number algorithm retracts an evicted record but leaves its sort key group in the
      // buffer and in the state until the next record pushes into the Top-N (see 3-runtime.html).
      var isEvicted = function (i) { return i + 1 > rankEnd; };
      var buffer = table(['名次', 'sortKey', '记录'], s.buffer.map(function (r, i) {
        var record = esc(r[1].slice(1).join(', '));
        if (isEvicted(i)) { record += ' <span class="tag">已撤回，待清理</span>'; }
        return [i + 1, esc(r[0]), record];
      }), isEvicted);
      var hint = s.buffer.some(function (r, i) { return isEvicted(i); }) ?
        '<p class="hint">灰色的记录已经撤回：它的名次超出了 Top-' + rankEnd + '，不再属于结果。' +
        '它所在的排序键分组要等到下一次有记录挤入时才从缓冲与状态中清理。</p>' : '';
      var state;
      if (mode === 'append') {
        state = table(['sortKey', '记录列表'], s.dataState.map(function (e) {
          return [esc(e[0]), esc(e[1].map(function (r) { return r.slice(1).join(', '); }).join(' | '))];
        }));
      } else {
        state = table(['记录（rowKey = product）', '组内序号 innerRank'], s.dataState.map(function (e) {
          return [esc(e[0].slice(1).join(', ')), esc(e[1])];
        }));
      }
      return '<h5>TopNBuffer（堆内 TreeMap，按 sortKey 排序）</h5>' + buffer + hint +
        '<h5>' + esc(MODE[mode]) + '</h5>' + state;
    }
    if (mode === 'retract') {
      return '<h5>ValueState sorted-map（sortKey 到记录数）</h5>' +
        table(['sortKey', '记录数'], s.sortedMap.map(function (e) { return [esc(e[0]), esc(e[1])]; })) +
        '<h5>MapState data-state（sortKey 到记录列表）</h5>' +
        table(['sortKey', '记录'], s.dataState.map(function (e) {
          return [esc(e[0]), esc(e[1].map(function (r) { return r.slice(1).join(', '); }).join(' | '))];
        }));
    }
    if (mode === 'top1') {
      return '<h5>' + esc(MODE.top1) + '</h5>' + table(['当前 Top-1 行'],
        s.row ? [[esc(s.row.join(', '))]] : []);
    }
    return '<h5>' + esc(MODE.firstn) + '</h5>' + table(['已输出行数'], [[esc(s.count)]]);
  }

  function fold(steps) {
    var rows = [];
    steps.forEach(function (st) {
      st.out.forEach(function (m) {
        var key = JSON.stringify(m[1]);
        if (m[0] === '+I' || m[0] === '+U') {
          rows.push(key);
        } else {
          var i = rows.indexOf(key);
          if (i >= 0) { rows.splice(i, 1); }
        }
      });
    });
    return rows.map(function (r) { return JSON.parse(r); });
  }

  function render(root, c, idx, mode) {
    var steps = c.steps;
    var st = steps[idx];
    var key = st.in[1][0];
    var rankEnd = c.rankEnd || Infinity;
    var keys = [];
    steps.forEach(function (s) { if (keys.indexOf(s.in[1][0]) < 0) { keys.push(s.in[1][0]); } });
    var stateOf = function (k) {
      for (var i = 0; i < st.state.length; i++) { if (st.state[i].key === k) { return st.state[i]; } }
      return null;
    };

    var inputs = '<h5>到达 Rank 算子的输入（自上而下）</h5><ol>' + steps.map(function (s, i) {
      var extra = s.src ? ' <span class="src">来自 ' + esc(s.src.join(', ')) + '</span>' : '';
      return '<li class="' + (i === idx ? 'hi' : '') + '" data-step="' + i + '">' + line(s.in) + extra + '</li>';
    }).join('') + '</ol>';

    var others = keys.filter(function (k) { return k !== key; });
    var stateHtmlPart = '<h5>分区 <code>' + esc(key) + '</code> 的状态（处理完这一行之后）</h5>' +
      stateHtml(mode, stateOf(key), rankEnd);
    if (others.length) {
      stateHtmlPart += '<details><summary>其它分区：' + esc(others.join(', ')) + '</summary>' +
        others.map(function (k) {
          return '<h5>分区 <code>' + esc(k) + '</code></h5>' + stateHtml(mode, stateOf(k), rankEnd);
        }).join('') + '</details>';
    }

    var sofar = [];
    steps.slice(0, idx + 1).forEach(function (s, i) {
      s.out.forEach(function (m) { sofar.push('<li>' + line(m) + ' <span class="src">第 ' + (i + 1) + ' 步</span></li>'); });
    });
    var out = '<h5>这一步输出的变更消息</h5>' + (st.out.length ?
      '<ol>' + st.out.map(function (m) { return '<li class="hi">' + line(m) + '</li>'; }).join('') + '</ol>' :
      '<p class="empty">没有输出：这一行没有改变 Top-N 的结果。</p>') +
      '<h5>到目前为止的全部输出</h5>' + (sofar.length ? '<ol>' + sofar.join('') + '</ol>' : '<p class="empty">（空）</p>');

    var finalRows = fold(steps);
    var result = '<b>把变更流折叠后的最终结果</b>（+I、+U 加入，-U、-D 移除）' +
      table(finalRows[0] ? finalRows[0].map(function (_, i) {
        return ['category', 'product', 'value', 'row_num'][i] || ('col' + i);
      }) : [], finalRows.map(function (r) { return r.map(function (v) { return esc(v); }); }));

    root.innerHTML =
      '<div class="bar">' +
      '<button type="button" data-act="first" aria-label="第一步">|&lt;</button>' +
      '<button type="button" data-act="prev">上一步</button>' +
      '<button type="button" data-act="next">下一步</button>' +
      '<button type="button" data-act="play">自动播放</button>' +
      '<input type="range" min="0" max="' + (steps.length - 1) + '" value="' + idx + '" aria-label="步骤">' +
      '<span class="pos">第 ' + (idx + 1) + ' / ' + steps.length + ' 步</span>' +
      '<span class="src">键盘 ← / → 也可以切换</span>' +
      '</div>' +
      '<div class="cols"><div class="col">' + inputs + '</div><div class="col">' + stateHtmlPart + '</div>' +
      '<div class="col">' + out + '</div></div>' +
      '<div class="result">' + result + '</div>';
    root.querySelectorAll('li[data-step]').forEach(function (li) {
      li.style.cursor = 'pointer';
      li.onclick = function () { show(root, c, +li.getAttribute('data-step'), mode); };
    });
    var range = root.querySelector('input[type=range]');
    range.oninput = function () { show(root, c, +range.value, mode); };
    root.querySelectorAll('.bar button').forEach(function (b) {
      b.onclick = function () {
        var act = b.getAttribute('data-act');
        if (act === 'play') { togglePlay(root, c, mode); return; }
        stopPlay(root);
        show(root, c, act === 'first' ? 0 : Math.max(0, Math.min(steps.length - 1, idx + (act === 'next' ? 1 : -1))), mode);
      };
    });
    root.querySelector('[data-act=prev]').disabled = idx === 0;
    root.querySelector('[data-act=next]').disabled = idx === steps.length - 1;
  }

  function show(root, c, idx, mode) {
    root._idx = idx;
    render(root, c, idx, mode);
  }

  function stopPlay(root) {
    if (root._timer) { clearInterval(root._timer); root._timer = null; }
  }

  function togglePlay(root, c, mode) {
    if (root._timer) { stopPlay(root); return; }
    root._timer = setInterval(function () {
      if (root._idx >= c.steps.length - 1) { stopPlay(root); return; }
      show(root, c, root._idx + 1, mode);
    }, 1500);
  }

  function init(root) {
    var c = DATA[root.getAttribute('data-case')];
    if (!c) { root.textContent = '缺少推演数据：请先运行 python3 tools/simulate.py --json 与 python3 tools/build.py'; return; }
    var mode = modeOf(c);
    show(root, c, 0, mode);
    root.tabIndex = 0;
    root.onkeydown = function (e) {
      if (e.key === 'ArrowRight') { show(root, c, Math.min(c.steps.length - 1, root._idx + 1), mode); e.preventDefault(); }
      if (e.key === 'ArrowLeft') { show(root, c, Math.max(0, root._idx - 1), mode); e.preventDefault(); }
    };
  }

  document.querySelectorAll('.stepper').forEach(init);

  // mark the page in the navigation
  var page = location.pathname.split('/').pop() || 'index.html';
  document.querySelectorAll('header.top nav a').forEach(function (a) {
    if (a.getAttribute('href') === page) { a.className = 'active'; }
  });
})();
