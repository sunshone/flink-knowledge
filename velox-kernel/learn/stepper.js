(function () {
  'use strict';

  function init(root) {
    var pages = Array.prototype.slice.call(root.querySelectorAll('.page'));
    if (!pages.length) { return; }
    var pos = root.querySelector('.pos');
    var ttl = root.querySelector('.ttl');
    var prev = root.querySelector('.prev');
    var next = root.querySelector('.next');
    var play = root.querySelector('.play');
    var idx = 0;
    var timer = null;

    function show(i) {
      idx = Math.max(0, Math.min(pages.length - 1, i));
      pages.forEach(function (p, k) { p.hidden = k !== idx; });
      if (pos) { pos.textContent = (idx + 1) + ' / ' + pages.length; }
      if (ttl) { ttl.textContent = pages[idx].getAttribute('data-title') || ''; }
      if (prev) { prev.disabled = idx === 0; }
      if (next) { next.disabled = idx === pages.length - 1; }
    }

    function stop() {
      if (timer) { clearInterval(timer); timer = null; }
      if (play) { play.textContent = '播放'; }
    }

    if (prev) { prev.onclick = function () { stop(); show(idx - 1); }; }
    if (next) { next.onclick = function () { stop(); show(idx + 1); }; }
    if (play) {
      play.onclick = function () {
        if (timer) { stop(); return; }
        play.textContent = '停止';
        timer = setInterval(function () {
          if (idx >= pages.length - 1) { stop(); return; }
          show(idx + 1);
        }, 1600);
      };
    }
    root.tabIndex = 0;
    root.onkeydown = function (e) {
      if (e.key === 'ArrowRight') { stop(); show(idx + 1); e.preventDefault(); }
      if (e.key === 'ArrowLeft') { stop(); show(idx - 1); e.preventDefault(); }
    };
    show(0);
  }

  document.querySelectorAll('.lsteps').forEach(init);
})();
