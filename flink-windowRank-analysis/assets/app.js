/* Interactive walkthrough of the WindowRank operator (window Top-N).
 * The step data comes from demo-out/walkthrough.json, which tools/simulate.py produces with a
 * line-by-line port of the Flink sources and which is checked against the unit tests of Flink, the
 * output of the real job and the internal state of the original WindowRankProcessor. */
(function () {
  'use strict';

  var el = document.getElementById('data-walkthrough');
  var DATA = el ? JSON.parse(el.textContent) : {};
  var KIND = {'+I': 'k-i', '-U': 'k-ub', '+U': 'k-ua', '-D': 'k-d'};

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

  function pairs(rows) {
    return rows.map(function (r) { return '(' + r.join(', ') + ')'; }).join(' ');
  }

  function table(head, rows) {
    return '<table><thead><tr>' + head.map(function (h) { return '<th>' + h + '</th>'; }).join('') +
      '</tr></thead><tbody>' + rows.map(function (r) {
        return '<tr>' + r.map(function (cell) { return '<td>' + cell + '</td>'; }).join('') + '</tr>';
      }).join('') + '</tbody></table>';
  }

  function inText(st) {
    if (st.in[0] === 'ROW') {
      return '记录：auction ' + st.in[1][0] + '，bidder ' + st.in[1][1] + '，price ' + st.in[1][2] +
        '，所属窗口结束于 ' + st.in[1][3];
    }
    if (st.in[0] === 'WM') {
      return st.in[1] === 'MAX' ? '水位线 MAX_WATERMARK（输入结束）' : '水位线 ' + st.in[1];
    }
    return 'checkpoint 开始';
  }

  function stateHtml(st) {
    var buffer = table(['auction', '窗口结束', '缓冲中的记录 (bidder, price)'], st.buffer.map(function (b) {
      return [esc(b[0]), esc(b[1]), esc(pairs(b[2]))];
    }));
    var keyed = [];
    st.state.forEach(function (g) {
      g[2].forEach(function (e) {
        e[1].forEach(function (r) {
          keyed.push([esc(g[0]), esc(g[1]), esc(e[0]), esc('(' + r.join(', ') + ')')]);
        });
      });
    });
    var timers = table(['触发时间戳', 'auction', '窗口结束'], st.timers.map(function (t) {
      return [esc(t[0]), esc(t[1]), esc(t[2])];
    }));
    var late = st.late ? '<p class="hint">已丢弃 ' + st.late + ' 条迟到记录：它所属的窗口在此之前已经被水位线触发。</p>' : '';
    return '<h5>当前水位线：<code>' + esc(st.progress) + '</code>' + late + '</h5>' +
      '<h5>内存缓冲 RecordsWindowBuffer</h5>' + buffer +
      '<h5>keyed 状态 MapState window_rank</h5>' +
      table(['auction', '窗口结束', '排序键 price', '记录 (bidder, price)'], keyed) +
      '<h5>事件时间定时器（时间戳 = 窗口结束时间 − 1 毫秒）</h5>' + timers;
  }

  function render(root, c, idx) {
    var steps = c.steps;
    var st = steps[idx];
    var inputs = '<h5>到达 WindowRank 的输入（自上而下）</h5><ol>' + steps.map(function (s, i) {
      return '<li class="' + (i === idx ? 'hi' : '') + '" data-step="' + i + '">' + esc(inText(s)) + '</li>';
    }).join('') + '</ol>';

    var sofar = [];
    steps.slice(0, idx + 1).forEach(function (s, i) {
      s.out.forEach(function (m) { sofar.push('<li>' + line(m) + ' <span class="src">第 ' + (i + 1) + ' 步</span></li>'); });
    });
    var what = st.in[0] === 'WM' ? '水位线推进之后' : (st.in[0] === 'CKPT' ? 'checkpoint 开始之后' : '这一条记录处理完之后');
    var out = '<h5>这一步输出的变更消息</h5>' + (st.out.length ?
      '<ol>' + st.out.map(function (m) { return '<li class="hi">' + line(m) + '</li>'; }).join('') + '</ol>' :
      '<p class="empty">没有输出：窗口 Top-N 只在窗口被水位线触发时输出。</p>') +
      '<h5>到目前为止的全部输出</h5>' + (sofar.length ? '<ol>' + sofar.join('') + '</ol>' : '<p class="empty">（空）</p>');

    var head = ['auction', 'bidder', 'price', '窗口结束'];
    if (c.rownum) { head.push('rownum'); }
    var result = '<b>全部输出</b>（每行是一条 +I 消息，前面的数字是步骤号）' + sofar.length +
      '<ol class="final">' + sofar.join('') + '</ol><p class="hint">列顺序：' + head.join('，') +
      '。输出 ' + sofar.length + ' 行。</p>';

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
      '<div class="cols"><div class="col">' + inputs + '</div><div class="col">' +
      '<h5>' + what + '的内部状态</h5>' + stateHtml(st) + '</div>' +
      '<div class="col">' + out + '</div></div>' +
      '<div class="result">' + result + '</div>';
    root.querySelectorAll('li[data-step]').forEach(function (li) {
      li.style.cursor = 'pointer';
      li.onclick = function () { show(root, c, +li.getAttribute('data-step')); };
    });
    var range = root.querySelector('input[type=range]');
    range.oninput = function () { show(root, c, +range.value); };
    root.querySelectorAll('.bar button').forEach(function (b) {
      b.onclick = function () {
        var act = b.getAttribute('data-act');
        if (act === 'play') { togglePlay(root, c); return; }
        stopPlay(root);
        show(root, c, act === 'first' ? 0 : Math.max(0, Math.min(steps.length - 1, idx + (act === 'next' ? 1 : -1))));
      };
    });
    root.querySelector('[data-act=prev]').disabled = idx === 0;
    root.querySelector('[data-act=next]').disabled = idx === steps.length - 1;
  }

  function show(root, c, idx) {
    root._idx = idx;
    render(root, c, idx);
  }

  function stopPlay(root) {
    if (root._timer) { clearInterval(root._timer); root._timer = null; }
  }

  function togglePlay(root, c) {
    if (root._timer) { stopPlay(root); return; }
    root._timer = setInterval(function () {
      if (root._idx >= c.steps.length - 1) { stopPlay(root); return; }
      show(root, c, root._idx + 1);
    }, 1500);
  }

  function init(root) {
    var c = DATA[root.getAttribute('data-case')];
    if (!c) { root.textContent = '缺少推演数据：请先运行 bash verify/run.sh 与 python3 tools/build.py'; return; }
    show(root, c, 0);
    root.tabIndex = 0;
    root.onkeydown = function (e) {
      if (e.key === 'ArrowRight') { show(root, c, Math.min(c.steps.length - 1, root._idx + 1)); e.preventDefault(); }
      if (e.key === 'ArrowLeft') { show(root, c, Math.max(0, root._idx - 1)); e.preventDefault(); }
    };
  }

  document.querySelectorAll('.stepper').forEach(init);

  // mark the page in the navigation
  var page = location.pathname.split('/').pop() || 'index.html';
  document.querySelectorAll('header.top nav a').forEach(function (a) {
    if (a.getAttribute('href') === page) { a.className = 'active'; }
  });
})();
