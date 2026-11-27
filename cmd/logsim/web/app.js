// logsim visualization — vanilla canvas, no external dependencies.
const COLORS = {
  p50: '#67d39b', p99: '#ff7a70', disk: '#f2c14e', log: '#b48ef7',
  occ: '#5db4ff', q: '#ff9d5c',
  lock: '#ff7a70', diskq: '#f2c14e', disksvc: '#67d39b',
  queue: '#b48ef7', pipe: '#4fc3f7', running: '#3d4c68',
};
const REASON_COLORS = {
  running: COLORS.running, disk_write: COLORS.disksvc, lock_wait: COLORS.lock,
  queue_wait: COLORS.queue, pipe_wait: COLORS.pipe,
};

let current = null;

async function loadRuns() {
  const names = await fetch('/api/runs').then(r => r.json());
  const sel = document.getElementById('runSelect');
  sel.innerHTML = '';
  names.forEach(n => {
    const o = document.createElement('option');
    o.value = n; o.textContent = n;
    sel.appendChild(o);
  });
  if (names.length) { sel.value = names[0]; loadRun(names[0]); }
}

async function loadRun(name) {
  current = await fetch('/api/run?name=' + encodeURIComponent(name)).then(r => r.json());
  renderMeta();
  drawLatency();
  drawStates();
  drawOccupancy();
  drawBreakdown();
  renderVerdict();
  renderLoss();
}

function renderMeta() {
  const s = current.scenario;
  document.getElementById('scenarioMeta').textContent =
    `${s.name} · profile=${s.profile.name} · logger=${s.logger_mode}` +
    `${s.full_policy ? '/' + s.full_policy : ''} · duration=${s.duration}`;
}

function ctx(id) {
  const c = document.getElementById(id);
  const dpr = window.devicePixelRatio || 1;
  const w = c.clientWidth, h = parseInt(c.getAttribute('height'));
  c.width = w * dpr; c.height = h * dpr;
  const g = c.getContext('2d');
  g.scale(dpr, dpr);
  return { g, w, h };
}

function axes(g, w, h, pad, xMax, yMax, yLabel) {
  g.strokeStyle = '#2c3a55'; g.lineWidth = 1;
  g.beginPath(); g.moveTo(pad.l, pad.t); g.lineTo(pad.l, h - pad.b); g.lineTo(w - pad.r, h - pad.b); g.stroke();
  g.fillStyle = '#8593ab'; g.font = '10px sans-serif';
  for (let i = 0; i <= 4; i++) {
    const y = pad.t + (h - pad.t - pad.b) * i / 4;
    const val = yMax * (1 - i / 4);
    g.fillText(formatVal(val, yLabel), 4, y + 3);
    g.strokeStyle = '#1d2738';
    g.beginPath(); g.moveTo(pad.l, y); g.lineTo(w - pad.r, y); g.stroke();
  }
  g.fillText('0ms', pad.l - 2, h - pad.b + 12);
  g.fillText(Math.round(xMax / 1000) + 's', w - pad.r - 12, h - pad.b + 12);
}

function formatVal(v, label) {
  if (label === 'us') return Math.round(v) + 'us';
  if (v >= 1000) return (v / 1000).toFixed(1) + 'ms';
  return Math.round(v) + 'ms';
}

function line(g, pts, xMax, yMax, w, h, pad, color, width) {
  g.strokeStyle = color; g.lineWidth = width || 2; g.beginPath();
  pts.forEach((p, i) => {
    const x = pad.l + (p.x / xMax) * (w - pad.l - pad.r);
    const y = h - pad.b - (p.y / yMax) * (h - pad.t - pad.b);
    i ? g.lineTo(x, y) : g.moveTo(x, y);
  });
  g.stroke();
}

function drawLatency() {
  const { g, w, h } = ctx('latencyChart');
  const pad = { l: 56, r: 12, t: 10, b: 22 };
  const rs = current.request_series, ds = current.disk_series;
  if (!rs || !rs.length) return;
  const xMax = rs[rs.length - 1].elapsed_ms;
  const p99 = rs.map(b => ({ x: b.elapsed_ms, y: b.p99_us / 1000 }));
  const p50 = rs.map(b => ({ x: b.elapsed_ms, y: b.p50_us / 1000 }));
  const logT = rs.map(b => ({ x: b.elapsed_ms, y: b.mean_log_us / 1000 }));
  const diskL = (ds || []).map(b => ({ x: b.elapsed_ms, y: b.latency_us / 1000 }));
  const yMax = Math.max(...p99.map(p => p.y), ...diskL.map(p => p.y), 1) * 1.1;
  axes(g, w, h, pad, xMax, yMax, 'ms');
  line(g, diskL, xMax, yMax, w, h, pad, COLORS.disk, 2);
  line(g, logT, xMax, yMax, w, h, pad, COLORS.log, 1.5);
  line(g, p50, xMax, yMax, w, h, pad, COLORS.p50, 2);
  line(g, p99, xMax, yMax, w, h, pad, COLORS.p99, 2.5);
}

function drawStates() {
  const { g, w, h } = ctx('stateChart');
  const pad = { l: 40, r: 12, t: 10, b: 22 };
  const ss = current.state_series;
  if (!ss || !ss.length) return;
  const xMax = ss[ss.length - 1].elapsed_ms;
  const reasons = new Set();
  ss.forEach(b => Object.keys(b.reasons).forEach(r => reasons.add(r)));
  const reasonList = [...reasons].sort();
  const yMax = Math.max(...ss.map(b => b.total), 1);
  g.fillStyle = '#8593ab'; g.font = '10px sans-serif';
  g.fillText('goroutines', 4, pad.t + 4);
  // stacked area
  reasonList.forEach(r => {
    g.fillStyle = REASON_COLORS[r] || '#607090';
    g.beginPath();
    let started = false;
    let prevCum = 0;
    ss.forEach(b => {
      const cum = cumBelow(b, reasonList, r);
      const x = pad.l + (b.elapsed_ms / xMax) * (w - pad.l - pad.r);
      const yTop = h - pad.b - ((cum + (b.reasons[r] || 0)) / yMax) * (h - pad.t - pad.b);
      const yBot = h - pad.b - (cum / yMax) * (h - pad.t - pad.b);
      if (!started) { g.moveTo(x, yBot); started = true; }
      g.lineTo(x, yTop);
      prevCum = cum;
    });
    for (let i = ss.length - 1; i >= 0; i--) {
      const b = ss[i];
      const cum = cumBelow(b, reasonList, r);
      const x = pad.l + (b.elapsed_ms / xMax) * (w - pad.l - pad.r);
      const yBot = h - pad.b - (cum / yMax) * (h - pad.t - pad.b);
      g.lineTo(x, yBot);
    }
    g.closePath(); g.fill();
  });
  g.strokeStyle = '#2c3a55';
  g.beginPath(); g.moveTo(pad.l, h - pad.b); g.lineTo(w - pad.r, h - pad.b); g.stroke();
  // legend
  const lg = document.getElementById('stateLegend');
  lg.innerHTML = reasonList.map(r =>
    `<span><i class="sw" style="background:${REASON_COLORS[r] || '#607090'}"></i>${r}</span>`).join('');
}

function cumBelow(bucket, order, reason) {
  let sum = 0;
  for (const r of order) {
    if (r === reason) break;
    sum += bucket.reasons[r] || 0;
  }
  return sum;
}

function drawOccupancy() {
  const { g, w, h } = ctx('occChart');
  const pad = { l: 56, r: 40, t: 10, b: 22 };
  const os = current.occupancy_series;
  if (!os || !os.length) return;
  const xMax = os[os.length - 1].elapsed_ms;
  const frac = os.map(b => ({ x: b.elapsed_ms, y: b.cap_bytes ? b.used_bytes / b.cap_bytes : 0 }));
  const yMax = 1.05;
  g.fillStyle = '#8593ab'; g.font = '10px sans-serif';
  g.fillText('占用率', 8, pad.t + 4);
  g.strokeStyle = '#2c3a55';
  g.beginPath(); g.moveTo(pad.l, pad.t); g.lineTo(pad.l, h - pad.b); g.lineTo(w - pad.r, h - pad.b); g.stroke();
  [0.25, 0.5, 0.75, 1].forEach(f => {
    const y = h - pad.b - f / yMax * (h - pad.t - pad.b);
    g.fillStyle = '#8593ab'; g.fillText(Math.round(f * 100) + '%', 8, y + 3);
  });
  g.fillStyle = COLORS.occ; g.globalAlpha = 0.85;
  g.beginPath();
  frac.forEach((p, i) => {
    const x = pad.l + (p.x / xMax) * (w - pad.l - pad.r);
    const y = h - pad.b - (p.y / yMax) * (h - pad.t - pad.b);
    i ? g.lineTo(x, y) : g.moveTo(x, y);
  });
  g.lineTo(pad.l + (w - pad.l - pad.r), h - pad.b);
  g.lineTo(pad.l, h - pad.b);
  g.closePath(); g.fill(); g.globalAlpha = 1;
  // queue depth on right axis
  const qMax = Math.max(...os.map(b => b.queue_depth), 1);
  const qPts = os.map(b => ({ x: b.elapsed_ms, y: b.queue_depth / qMax }));
  line(g, qPts.map(p => ({ x: p.x, y: p.y * yMax })), xMax, yMax, w, h, pad, COLORS.q, 1.5);
  g.fillStyle = COLORS.q; g.fillText('队列峰值 ' + qMax, w - pad.r - 70, pad.t + 4);
}

function drawBreakdown() {
  const { g, w, h } = ctx('breakdownChart');
  const pad = { l: 56, r: 12, t: 10, b: 22 };
  const rs = current.request_series;
  if (!rs || !rs.length) return;
  const xMax = rs[rs.length - 1].elapsed_ms;
  const series = [
    ['mean_lock_wait_us', COLORS.lock],
    ['mean_disk_queue_us', COLORS.diskq],
    ['mean_disk_svc_us', COLORS.disksvc],
    ['mean_queue_wait_us', COLORS.queue],
    ['mean_pipe_wait_us', COLORS.pipe],
  ];
  const yMax = Math.max(...rs.flatMap(b => series.map(([k]) => b[k] || 0)), 1) * 1.1;
  axes(g, w, h, pad, xMax, yMax, 'us');
  series.forEach(([k, color]) => {
    line(g, rs.map(b => ({ x: b.elapsed_ms, y: b[k] || 0 })), xMax, yMax, w, h, pad, color, 1.8);
  });
}

let reportCache = null;

async function loadReport() {
  try {
    reportCache = await fetch('/api/report').then(r => r.ok ? r.json() : null);
  } catch (e) {
    reportCache = null;
  }
}

function findVerdict(name) {
  if (!reportCache || !Array.isArray(reportCache.runs)) return null;
  return reportCache.runs.find(r => r.scenario === name)?.verdict || null;
}

function renderVerdict() {
  const stacks = current.stack_series || [];
  const counts = {};
  stacks.forEach(s => s.signatures.forEach(sig => {
    counts[sig.kind] = (counts[sig.kind] || 0) + sig.count;
  }));
  const total = Object.values(counts).reduce((a, b) => a + b, 0) || 1;
  const rows = Object.entries(counts).sort((a, b) => b[1] - a[1])
    .map(([k, v]) => `${k.padEnd(24)} ${v} 次采样  (${(100 * v / total).toFixed(1)}%)`);

  const v = findVerdict(current.scenario.name);
  let header = '栈画像分类统计（黑盒输入之一；另一输入为延迟/吞吐曲线）:\n' + (rows.join('\n') || '（无阻塞采样）');
  if (v) {
    const flag = v.caused_by_logging ? '【日志导致】' : '【非日志主因】';
    header += `\n\n黑盒判定 ${flag} ${v.confidence} 置信度\n根因: ${v.root_cause}`;
    if (v.spike_window_ms && v.spike_window_ms.length === 2) {
      header += `\n异常窗口: ${v.spike_window_ms[0]}ms – ${v.spike_window_ms[1]}ms`;
    }
    if (v.evidence && v.evidence.length) {
      header += '\n证据:\n  - ' + v.evidence.join('\n  - ');
    }
  } else {
    header += '\n\n（该场景暂无 matrix 报告判定，仅展示原始栈采样）';
  }
  document.getElementById('verdict').textContent = header;
}

function renderLoss() {
  const l = current.loss || {};
  const cells = [
    ['尝试写入总行数', l.total_lines_attempted],
    ['已接受', l.accepted],
    ['主动丢弃(drop)', l.dropped],
    ['已持久化到文件', l.durable],
    ['崩溃时驻留内存(估算)', l.resident],
    ['采集器落盘行数', l.collector_durable || 0],
  ];
  document.getElementById('loss').innerHTML = cells.map(([k, v]) =>
    `<div class="cell"><div class="num">${v ?? '-'}</div><div class="lbl">${k}</div></div>`).join('');
}

document.getElementById('runSelect').addEventListener('change', e => loadRun(e.target.value));
document.getElementById('reload').addEventListener('click', loadRuns);
window.addEventListener('resize', () => { if (current) { loadRun(document.getElementById('runSelect').value); } });
loadReport();
loadRuns();
