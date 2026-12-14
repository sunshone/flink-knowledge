/* Navigation highlight of the memory-model pages. There is no interactive walkthrough in this
 * project: the pages describe data structures, not a per-record runtime simulation. */
(function () {
  'use strict';

  var page = location.pathname.split('/').pop() || 'index.html';
  document.querySelectorAll('header.top nav a').forEach(function (a) {
    if (a.getAttribute('href') === page) { a.className = 'active'; }
  });
})();
