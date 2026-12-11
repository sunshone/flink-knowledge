/* Headless check of assets/app.js (the interactive walkthrough). Run it with the JDK script engine:
 *   jjs tools/check_stepper.js -- <project root>   (Nashorn, Java 8)  */
var root_dir = arguments[0];
function rf(p) { return String(new java.util.Scanner(new java.io.File(p)).useDelimiter('\\A').next()); }
var walk = JSON.parse(rf(root_dir + '/demo-out/walkthrough.json'));
var code = rf(root_dir + '/assets/app.js');
var cases = ['caseA', 'caseB', 'caseA2', 'caseB2', 'caseC', 'caseD', 'caseE', 'caseF'];
var problems = 0;
function makeRoot(name) {
  return {
    _name: name, innerHTML: '', textContent: '', tabIndex: 0, onkeydown: null, _timer: null, _idx: 0,
    getAttribute: function (a) { return a === 'data-case' ? name : null; },
    querySelectorAll: function () { return []; },
    querySelector: function () { return {disabled: false, oninput: null, onclick: null}; }
  };
}
var roots = cases.map(makeRoot);
var document = {
  getElementById: function (id) { return id === 'data-walkthrough' ? {textContent: JSON.stringify(walk)} : null; },
  querySelectorAll: function (sel) { return sel === '.stepper' ? roots : []; }
};
var location = {pathname: '/x/1-principle.html'};
eval(code);
cases.forEach(function (name, i) {
  var root = roots[i];
  var last = -1;
  for (var k = 0; k < 40; k++) {
    if (root._idx === last) { break; }
    last = root._idx;
    if (root.innerHTML.indexOf('undefined') >= 0 || root.innerHTML.indexOf('NaN') >= 0) {
      print('PROBLEM ' + name + ' step ' + (last + 1) + ': undefined/NaN in output'); problems++;
    }
    if (root.innerHTML.indexOf('<table') < 0) { print('PROBLEM ' + name + ' step ' + (last + 1) + ': no table'); problems++; }
    root.onkeydown({key: 'ArrowRight', preventDefault: function () {}});
  }
  var m = root.innerHTML.match(/第 (\d+) \/ (\d+) 步/);
  var res = root.innerHTML.substring(root.innerHTML.indexOf('把变更流折叠后的最终结果'));
  var rows = (res.match(/<tr>/g) || []).length - 1;
  print('ok ' + name + ': ' + m[2] + ' steps rendered, final rows: ' + rows);
  root.onkeydown({key: 'ArrowLeft', preventDefault: function () {}});
  if (root._idx !== +m[2] - 2) { print('PROBLEM ' + name + ': ArrowLeft did not step back'); problems++; }
});
// Rows beyond the rank end stay in the heap buffer of the with-row-number algorithm until the next
// record pushes into the Top-N. They must be marked as evicted (cases A2 step 3 and C step 4), and the
// without-row-number algorithm never keeps them (case B2 step 3 has exactly two rows and no mark).
function count(text, re) { return (text.match(re) || []).length; }
function openCase(name) {
  var root = makeRoot(name);
  new Function('document', 'location', code)(
    {getElementById: function (id) { return id === 'data-walkthrough' ? {textContent: JSON.stringify(walk)} : null; },
     querySelectorAll: function (sel) { return sel === '.stepper' ? [root] : []; }},
    {pathname: '/x/1-principle.html'});
  return root;
}
[['caseA2', 3, 1], ['caseB2', 3, 0], ['caseC', 4, 1], ['caseA', 2, 0]].forEach(function (spec) {
  var root = openCase(spec[0]);
  for (var i = 1; i < spec[1]; i++) { root.onkeydown({key: 'ArrowRight', preventDefault: function () {}}); }
  var marks = count(root.innerHTML, /class="evicted"/g);
  var tags = count(root.innerHTML, /已撤回，待清理/g);
  var hints = count(root.innerHTML, /灰色的记录已经撤回/g);
  var ok = marks === spec[2] && tags === spec[2] && hints === (spec[2] > 0 ? 1 : 0);
  if (!ok) { problems++; }
  print((ok ? 'ok   ' : 'PROBLEM ') + spec[0] + ' step ' + spec[1] + ': evicted rows=' + marks +
    ' (expected ' + spec[2] + '), hints=' + hints);
});
print('problems: ' + problems);
