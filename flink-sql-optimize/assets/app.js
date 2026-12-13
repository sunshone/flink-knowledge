/* Navigation highlight of the analysis pages. There is no interactive walkthrough in this
 * project: the planner phases leave no per-record runtime state to step through. */
(function () {
  'use strict';

  var page = location.pathname.split('/').pop() || 'index.html';
  document.querySelectorAll('header.top nav a').forEach(function (a) {
    if (a.getAttribute('href') === page) { a.className = 'active'; }
  });
})();
