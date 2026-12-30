/* Manual column resizing for tables: drag a header cell's right edge to resize.
 * Double-click the handle to restore the table's original layout. */
(function () {
  'use strict';

  var MIN_WIDTH = 48;
  var CELL_CLASS = 'col-resize-cell';
  var HANDLE_CLASS = 'col-resize-handle';
  var STYLE_ID = 'col-resize-style';

  function injectStyle() {
    if (document.getElementById(STYLE_ID)) { return; }
    var style = document.createElement('style');
    style.id = STYLE_ID;
    style.textContent =
      'th.' + CELL_CLASS + '{position:relative;}' +
      '.' + HANDLE_CLASS + '{position:absolute;top:0;right:-4px;width:8px;height:100%;' +
      'cursor:col-resize;user-select:none;-webkit-user-select:none;touch-action:none;z-index:3;}' +
      '.' + HANDLE_CLASS + ':hover,.' + HANDLE_CLASS + '.active{background:rgba(9,105,218,.25);}' +
      'body.col-resizing{cursor:col-resize;user-select:none;-webkit-user-select:none;}';
    document.head.appendChild(style);
  }

  function headerCells(table) {
    var row = null;
    if (table.tHead && table.tHead.rows.length) {
      row = table.tHead.rows[0];
    } else if (table.rows && table.rows.length) {
      row = table.rows[0];
    }
    if (!row) { return []; }
    var cells = [];
    for (var i = 0; i < row.cells.length; i++) {
      var cell = row.cells[i];
      if (cell.tagName !== 'TH') { return []; }
      if (cell.colSpan !== 1 || cell.rowSpan !== 1) { return []; }
      cells.push(cell);
    }
    return cells;
  }

  function resetTable(table, cells) {
    table.style.tableLayout = '';
    table.style.width = '';
    cells.forEach(function (cell) { cell.style.width = ''; });
    delete table.dataset.colResizeInit;
  }

  function initTable(table) {
    if (table.dataset.colResizeReady === '1') { return; }
    if (table.closest && table.closest('.stepper')) { return; }
    var cells = headerCells(table);
    if (cells.length < 2) { return; }
    table.dataset.colResizeReady = '1';

    cells.forEach(function (cell, index) {
      cell.classList.add(CELL_CLASS);
      var handle = document.createElement('span');
      handle.className = HANDLE_CLASS;
      handle.setAttribute('role', 'separator');
      handle.setAttribute('aria-orientation', 'vertical');
      handle.title = '拖动调整列宽，双击恢复';
      handle.addEventListener('dblclick', function (e) {
        e.preventDefault();
        e.stopPropagation();
        resetTable(table, cells);
      });
      handle.addEventListener('pointerdown', function (e) {
        if (e.button !== undefined && e.button !== 0) { return; }
        e.preventDefault();
        e.stopPropagation();
        var widths = cells.map(function (c) { return c.getBoundingClientRect().width; });
        var total = widths.reduce(function (a, b) { return a + b; }, 0);
        var startX = e.clientX;
        var isLast = index === cells.length - 1;

        if (table.dataset.colResizeInit !== '1') {
          table.style.tableLayout = 'fixed';
          table.style.width = total + 'px';
          cells.forEach(function (c, k) { c.style.width = widths[k] + 'px'; });
          table.dataset.colResizeInit = '1';
        }

        handle.classList.add('active');
        document.body.classList.add('col-resizing');
        if (handle.setPointerCapture) {
          try { handle.setPointerCapture(e.pointerId); } catch (err) {}
        }

        function onMove(ev) {
          var dx = ev.clientX - startX;
          if (isLast) {
            dx = Math.max(MIN_WIDTH - widths[index], dx);
            cells[index].style.width = (widths[index] + dx) + 'px';
            table.style.width = (total + dx) + 'px';
          } else {
            var minDx = MIN_WIDTH - widths[index];
            var maxDx = widths[index + 1] - MIN_WIDTH;
            if (maxDx < minDx) { maxDx = minDx; }
            dx = Math.max(minDx, Math.min(dx, maxDx));
            cells[index].style.width = (widths[index] + dx) + 'px';
            cells[index + 1].style.width = (widths[index + 1] - dx) + 'px';
          }
        }
        function onUp(ev) {
          handle.classList.remove('active');
          document.body.classList.remove('col-resizing');
          if (handle.releasePointerCapture) {
            try { handle.releasePointerCapture(ev.pointerId); } catch (err) {}
          }
          handle.removeEventListener('pointermove', onMove);
          handle.removeEventListener('pointerup', onUp);
          handle.removeEventListener('pointercancel', onUp);
        }
        handle.addEventListener('pointermove', onMove);
        handle.addEventListener('pointerup', onUp);
        handle.addEventListener('pointercancel', onUp);
      });
      cell.appendChild(handle);
    });
  }

  function init() {
    injectStyle();
    var tables = document.querySelectorAll('table');
    for (var i = 0; i < tables.length; i++) { initTable(tables[i]); }
  }

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', init);
  } else {
    init();
  }
})();
