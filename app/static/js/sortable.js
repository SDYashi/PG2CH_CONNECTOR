// Minimal, dependency-free table sorting for Bootstrap tables.
// Usage: add class "js-sortable" to any <table>.
// Adds clickable header sorting for all columns.
// Skip sorting for a header by adding: <th data-nosort="true">...</th>

(function () {
  function getCellText(td) {
    if (!td) return '';
    var attr = td.getAttribute('data-sort');
    var text = (attr !== null) ? attr : (td.textContent || '');
    return String(text).trim();
  }

  function toNumberMaybe(s) {
    // Strip commas and percent signs, keep minus and dot.
    var cleaned = String(s).replace(/,/g, '').replace(/%/g, '').trim();
    if (cleaned === '') return null;
    var n = Number(cleaned);
    return Number.isFinite(n) ? n : null;
  }

  function compareValues(a, b, asc) {
    var na = toNumberMaybe(a);
    var nb = toNumberMaybe(b);
    var dir = asc ? 1 : -1;
    if (na !== null && nb !== null) {
      return (na - nb) * dir;
    }
    return a.localeCompare(b, undefined, { numeric: true, sensitivity: 'base' }) * dir;
  }

  function makeSortable(table) {
    if (table.getAttribute('data-sortable-init') === '1') return;
    var thead = table.tHead;
    var tbody = table.tBodies && table.tBodies[0];
    if (!thead || !tbody) return;

    var headers = Array.prototype.slice.call(thead.rows[0].cells);
    headers.forEach(function (th, idx) {
      if (th.getAttribute('data-nosort') === 'true') return;
      th.style.cursor = 'pointer';
      th.title = th.title || 'Click to sort';

      th.addEventListener('click', function () {
        var current = th.getAttribute('data-sort-dir') || 'none';
        var asc = current !== 'asc';

        headers.forEach(function (h) { h.removeAttribute('data-sort-dir'); });
        th.setAttribute('data-sort-dir', asc ? 'asc' : 'desc');

        var rows = Array.prototype.slice.call(tbody.rows);
        rows.sort(function (r1, r2) {
          var a = getCellText(r1.cells[idx]);
          var b = getCellText(r2.cells[idx]);
          return compareValues(a, b, asc);
        });

        // Re-attach in sorted order.
        rows.forEach(function (r) { tbody.appendChild(r); });

        // Re-number S.No column if present as first cell.
        var renumber = table.getAttribute('data-renumber') !== 'false';
        if (renumber) {
          Array.prototype.slice.call(tbody.rows).forEach(function (r, i) {
            if (r.cells.length > 0 && r.cells[0].getAttribute('data-serial') === 'true') {
              r.cells[0].textContent = String(i + 1);
            }
          });
        }
      });
    });

    table.setAttribute('data-sortable-init', '1');
  }

  function init() {
    var tables = document.querySelectorAll('table.js-sortable');
    for (var i = 0; i < tables.length; i++) {
      makeSortable(tables[i]);
    }
  }

  // Allow pages that render rows dynamically to re-init sorting.
  window.initSortableTables = init;

  // Expose so dynamic tables (AJAX-rendered) can re-initialize sorting.
  window.initSortableTables = init;

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', init);
  } else {
    init();
  }
})();
