// jobqueue dashboard: plain JS, no build step, no dependencies.
//
// Escaping rule: job data (types, payloads, errors, keys) is untrusted text.
// It only ever reaches the page through textContent, `title` or `value`
// properties, never innerHTML, so it cannot become markup. The server's
// Content-Security-Policy (no inline script) is the second line of defence.
(() => {
  'use strict';

  const REFRESH_MS = 2000;
  const PAGE_SIZE = 50;
  const TYPE_PATTERN = /^[A-Za-z0-9_.:-]{1,100}$/;
  const STATUSES = ['READY', 'RUNNING', 'DONE', 'DEAD', 'CANCELLED'];
  const LABEL = { READY: 'Ready', RUNNING: 'Running', DONE: 'Done', DEAD: 'Dead', CANCELLED: 'Cancelled' };

  const $ = (id) => document.getElementById(id);

  const state = {
    status: '',
    type: '',
    /** Cursors of the pages before the current one; [] means the newest page. */
    cursorStack: [],
    cursor: null,
    nextCursor: null,
    lastRowsKey: '',
    expandedErrors: new Set(),
    timer: null,
    inFlight: false,
  };

  // ---------------------------------------------------------------- helpers

  /** Creates an element; `text` is set with textContent, so it is never parsed as HTML. */
  function el(tag, opts = {}, children = []) {
    const node = document.createElement(tag);
    if (opts.className) node.className = opts.className;
    if (opts.text !== undefined && opts.text !== null) node.textContent = String(opts.text);
    if (opts.title !== undefined && opts.title !== null) node.title = String(opts.title);
    if (opts.dataset) for (const [k, v] of Object.entries(opts.dataset)) node.dataset[k] = String(v);
    if (opts.attrs) for (const [k, v] of Object.entries(opts.attrs)) node.setAttribute(k, String(v));
    for (const child of children) if (child) node.append(child);
    return node;
  }

  const groupFmt = new Intl.NumberFormat('en');
  const compactFmt = new Intl.NumberFormat('en', { notation: 'compact', maximumFractionDigits: 1 });
  function formatCount(n) {
    return Math.abs(n) >= 10000 ? compactFmt.format(n) : groupFmt.format(n);
  }

  function formatDuration(seconds) {
    const s = Math.max(0, Math.round(seconds));
    if (s < 60) return `${s} s`;
    if (s < 3600) return `${Math.floor(s / 60)} min ${s % 60} s`;
    if (s < 86400) return `${Math.floor(s / 3600)} h ${Math.floor((s % 3600) / 60)} min`;
    return `${Math.floor(s / 86400)} d ${Math.floor((s % 86400) / 3600)} h`;
  }

  /** "12 s ago" / "in 3 min", relative to the server clock when we have it. */
  function relativeTime(iso, nowMs) {
    if (!iso) return '–';
    const diff = (new Date(iso).getTime() - nowMs) / 1000;
    if (Math.abs(diff) < 1) return 'now';
    return diff < 0 ? `${formatDuration(-diff)} ago` : `in ${formatDuration(diff)}`;
  }

  async function api(path, options = {}) {
    const res = await fetch(path, {
      ...options,
      headers: { accept: 'application/json', ...(options.headers || {}) },
    });
    let body = null;
    try {
      body = await res.json();
    } catch {
      // Non-JSON body: handled below as a generic error.
    }
    if (!res.ok) {
      const err = new Error((body && body.error && body.error.message) || `HTTP ${res.status}`);
      err.code = body && body.error && body.error.code;
      err.status = res.status;
      throw err;
    }
    return body;
  }

  function showMessage(text, isError = false) {
    const m = $('message');
    m.textContent = text;
    m.classList.toggle('error', isError);
  }

  // ----------------------------------------------------------------- stats

  function renderStats(stats) {
    for (const s of STATUSES) $(`count-${s}`).textContent = formatCount(stats.counts[s]);
    $('ready-detail').textContent =
      stats.ready_scheduled > 0 ? `${formatCount(stats.ready_due)} due, ${formatCount(stats.ready_scheduled)} scheduled` : ' ';
    $('jps-10').textContent = stats.throughput.jobs_per_sec_10s.toFixed(1);
    $('jps-60').textContent = `60 s average: ${stats.throughput.jobs_per_sec_60s.toFixed(1)} jobs/s`;
    const oldest = stats.oldest_waiting;
    if (oldest) {
      $('oldest-age').textContent = formatDuration(oldest.waiting_seconds);
      $('oldest-detail').textContent = `#${oldest.id} · ${oldest.type} · priority ${oldest.priority}`;
    } else {
      $('oldest-age').textContent = 'None';
      $('oldest-detail').textContent = 'No job is waiting';
    }
  }

  // ------------------------------------------------------------------ jobs

  function statusCell(status) {
    return el('span', { className: 'status-cell', dataset: { status } }, [
      el('span', { className: 'dot', attrs: { 'aria-hidden': 'true' } }),
      el('span', { text: LABEL[status] || status }),
    ]);
  }

  function errorCell(job) {
    const current = job.status === 'DEAD' || (job.status === 'READY' && job.attempts > 0);
    const td = el('td', { className: current ? 'error-cell current' : 'error-cell' });
    if (!job.last_error) {
      td.append(el('span', { className: 'none', text: '–' }));
      return td;
    }
    const firstLine = job.last_error.split('\n')[0];
    const summary = el('summary', { text: firstLine, title: job.last_error });
    const details = el('details', {}, [summary, el('pre', { text: job.last_error })]);
    // Closed: the first line. Open: the full text below, so no repeat above it.
    const label = () => {
      summary.textContent = details.open ? 'Hide full error' : firstLine;
    };
    // Keep an expanded error open across the 2-second refreshes.
    details.open = state.expandedErrors.has(job.id);
    label();
    details.addEventListener('toggle', () => {
      if (details.open) state.expandedErrors.add(job.id);
      else state.expandedErrors.delete(job.id);
      label();
    });
    td.append(details);
    return td;
  }

  function actionCell(job) {
    const td = el('td', { className: 'actions' });
    if (job.status === 'READY') td.append(actionButton(job, 'cancel', 'Cancel'));
    if (job.status === 'DEAD') td.append(actionButton(job, 'retry', 'Retry'));
    return td;
  }

  function actionButton(job, action, label) {
    const button = el('button', { text: label, attrs: { type: 'button', 'aria-label': `${label} job ${job.id}` } });
    button.addEventListener('click', async () => {
      button.disabled = true;
      try {
        await api(`/jobs/${encodeURIComponent(job.id)}/${action}`, { method: 'POST' });
        showMessage(`Job ${job.id}: ${action === 'cancel' ? 'cancelled' : 'queued for retry'}.`);
      } catch (err) {
        // e.g. 409 when a worker claimed the job a moment before the click.
        showMessage(`Job ${job.id}: ${err.message}`, true);
      }
      state.lastRowsKey = ''; // force a redraw
      await refresh();
    });
    return button;
  }

  /** Relative-time cells of the rows on screen, updated in place each refresh. */
  let timeCells = [];

  function timeCell(iso, nowMs) {
    const td = el('td', { className: 'time', text: iso ? relativeTime(iso, nowMs) : '–', title: iso });
    if (iso) timeCells.push({ td, iso });
    return td;
  }

  function renderJobs(page, nowMs) {
    // Rebuild the rows only when the jobs changed, so keyboard focus (and
    // which button you were about to press) survives the refreshes that
    // bring nothing new. The "12 s ago" texts still tick, in place.
    const key = JSON.stringify(page.jobs);
    if (key === state.lastRowsKey) {
      for (const { td, iso } of timeCells) td.textContent = relativeTime(iso, nowMs);
      return;
    }
    state.lastRowsKey = key;
    timeCells = [];

    const rows = page.jobs.map((job) =>
      el('tr', {}, [
        el('td', { className: 'num mono', text: job.id }),
        el('td', { className: 'mono', text: job.type, title: job.idempotency_key ? `idempotency key: ${job.idempotency_key}` : null }),
        el('td', {}, [statusCell(job.status)]),
        el('td', { className: 'num', text: job.priority }),
        el('td', { className: 'num', text: `${job.attempts} / ${job.max_attempts}` }),
        timeCell(job.run_at, nowMs),
        timeCell(job.finished_at, nowMs),
        errorCell(job),
        actionCell(job),
      ]),
    );
    $('job-rows').replaceChildren(...rows);
    $('empty').hidden = page.jobs.length > 0;
    state.nextCursor = page.next_cursor;
    $('page-older').disabled = !page.next_cursor;
    $('page-newest').disabled = state.cursorStack.length === 0 && state.cursor === null;
  }

  // --------------------------------------------------------------- refresh

  function jobsQuery() {
    const q = new URLSearchParams({ limit: String(PAGE_SIZE) });
    if (state.status) q.set('status', state.status);
    if (state.type) q.set('type', state.type);
    if (state.cursor) q.set('cursor', state.cursor);
    return `/jobs?${q}`;
  }

  async function refresh() {
    if (state.inFlight) return;
    state.inFlight = true;
    clearTimeout(state.timer);
    try {
      const [stats, page] = await Promise.all([api('/stats'), api(jobsQuery())]);
      // Relative times use the database clock, like everything else.
      const nowMs = new Date(stats.as_of).getTime();
      renderStats(stats);
      renderJobs(page, nowMs);
      const updated = $('updated');
      updated.textContent = `Updated ${new Date().toLocaleTimeString()}`;
      updated.classList.remove('stale');
    } catch (err) {
      if (err.status === 400) {
        // The API answered: the request was wrong, not the connection.
        showMessage(`The API rejected the filter: ${err.message}`, true);
      } else {
        const updated = $('updated');
        updated.textContent = `Cannot reach the API (${err.message}); retrying…`;
        updated.classList.add('stale');
      }
    } finally {
      state.inFlight = false;
      state.timer = setTimeout(refresh, REFRESH_MS);
    }
  }

  function resetPaging() {
    state.cursorStack = [];
    state.cursor = null;
    state.lastRowsKey = '';
  }

  function init() {
    $('filter-status').addEventListener('change', (e) => {
      state.status = e.target.value;
      resetPaging();
      void refresh();
    });
    let typeTimer = null;
    $('filter-type').addEventListener('input', (e) => {
      clearTimeout(typeTimer);
      typeTimer = setTimeout(() => {
        const value = e.target.value.trim();
        // Same rule as the API (job types are letters, digits and _ . : -).
        // Checked here so a typo shows a hint instead of a failed refresh.
        const valid = value === '' || TYPE_PATTERN.test(value);
        e.target.setAttribute('aria-invalid', String(!valid));
        if (!valid) {
          showMessage('Type filter: use only letters, digits and _ . : - (the list still shows the last valid filter).', true);
          return;
        }
        showMessage('');
        state.type = value;
        resetPaging();
        void refresh();
      }, 300);
    });
    $('filters').addEventListener('submit', (e) => e.preventDefault());
    $('page-older').addEventListener('click', () => {
      if (!state.nextCursor) return;
      state.cursorStack.push(state.cursor);
      state.cursor = state.nextCursor;
      state.lastRowsKey = '';
      void refresh();
    });
    $('page-newest').addEventListener('click', () => {
      resetPaging();
      void refresh();
    });
    void refresh();
  }

  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', init);
  else init();
})();
