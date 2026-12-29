// Kotak obat — data disimpan di DuckDB-WASM, disalin ke IndexedDB browser setiap kali berubah.
import * as duckdb from 'https://cdn.jsdelivr.net/npm/@duckdb/duckdb-wasm@1.29.0/+esm';

const $ = i => document.getElementById(i);
const esc = s => String(s ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const pad = n => String(n).padStart(2, '0');
const todayStr = () => { const d = new Date(); return d.getFullYear() + '-' + pad(d.getMonth() + 1) + '-' + pad(d.getDate()); };
const pd = s => { if (!s) return null; const [y, m, d] = s.split('-').map(Number); return new Date(y, m - 1, d); };
const daysTo = s => { const d = pd(s); if (!d) return null; return Math.round((d - pd(todayStr())) / 864e5); };
const fmtD = s => { const d = pd(s); return d ? d.toLocaleDateString('id-ID', { day: 'numeric', month: 'short', year: 'numeric' }) : '–'; };
// Terima "2,5", "2.5", "1.000" (ribuan), "15.000,50". Kosong/tidak valid -> null.
const num = v => {
  v = String(v ?? '').trim().replace(/\s|rp/gi, '');
  if (!v) return null;
  if (v.includes(',')) v = v.replace(/\./g, '').replace(',', '.');
  else if (/^\d{1,3}(\.\d{3})+$/.test(v)) v = v.replace(/\./g, '');
  const n = Number(v);
  return Number.isFinite(n) && n >= 0 ? n : null;
};
const numStr = n => n == null ? '' : String(n).replace('.', ',');
const fmtN = n => n == null ? '–' : (+n).toLocaleString('id-ID', { maximumFractionDigits: 2 });
const fmtMg = n => (+n).toLocaleString('id-ID', { minimumFractionDigits: 1, maximumFractionDigits: 1 }) + ' mg';
const uid = () => Date.now().toString(36) + Math.random().toString(36).slice(2, 7);

let meds = [], filter = 'all', editId = null, logId = null, undoFn = null, tTimer = null, conn = null;

/* ---------- DuckDB ---------- */
const COLS = ['id', 'nama', 'zat', 'dosis', 'bentuk', 'satuan', 'stok', 'awal', 'per', 'kali', 'beli', 'exp', 'untuk', 'aturan', 'resep', 'siapa', 'simpan', 'harga', 'catatan', 'dibuat', 'diubah', 'produsen', 'zat2', 'dosis2', 'zat3', 'dosis3', 'zat4', 'dosis4'];
const KN = [['zat', 'dosis'], ['zat2', 'dosis2'], ['zat3', 'dosis3'], ['zat4', 'dosis4']];
const kand = m => KN.map(([z, d]) => ({ z: m[z], d: m[d] })).filter(k => k.z || k.d != null);
const SCHEMA = `
CREATE TABLE IF NOT EXISTS obat(
 id VARCHAR PRIMARY KEY, nama VARCHAR, zat VARCHAR, dosis DOUBLE, bentuk VARCHAR, satuan VARCHAR,
 stok DOUBLE, awal DOUBLE, per DOUBLE, kali DOUBLE, beli DATE, exp DATE, untuk VARCHAR, aturan VARCHAR,
 resep VARCHAR, siapa VARCHAR, simpan VARCHAR, harga DOUBLE, catatan VARCHAR, dibuat DOUBLE, diubah DOUBLE, produsen VARCHAR,
 zat2 VARCHAR, dosis2 DOUBLE, zat3 VARCHAR, dosis3 DOUBLE, zat4 VARCHAR, dosis4 DOUBLE);
CREATE OR REPLACE VIEW kandungan AS
 SELECT id AS obat_id, nama, 1 AS ke, zat, dosis FROM obat WHERE coalesce(zat,'') <> '' OR dosis IS NOT NULL
 UNION ALL SELECT id, nama, 2, zat2, dosis2 FROM obat WHERE coalesce(zat2,'') <> '' OR dosis2 IS NOT NULL
 UNION ALL SELECT id, nama, 3, zat3, dosis3 FROM obat WHERE coalesce(zat3,'') <> '' OR dosis3 IS NOT NULL
 UNION ALL SELECT id, nama, 4, zat4, dosis4 FROM obat WHERE coalesce(zat4,'') <> '' OR dosis4 IS NOT NULL;
CREATE TABLE IF NOT EXISTS pemakaian(id VARCHAR PRIMARY KEY, obat_id VARCHAR, t DOUBLE, n DOUBLE, catatan VARCHAR);`;

async function initDb() {
  const bundle = await duckdb.selectBundle(duckdb.getJsDelivrBundles());
  const url = URL.createObjectURL(new Blob([`importScripts("${bundle.mainWorker}");`], { type: 'text/javascript' }));
  const db = new duckdb.AsyncDuckDB(new duckdb.VoidLogger(), new Worker(url));
  await db.instantiate(bundle.mainModule, bundle.pthreadWorker);
  URL.revokeObjectURL(url);
  conn = await db.connect();
  await conn.query(SCHEMA);
}
const rows = res => res.toArray().map(r => {
  const o = r.toJSON();
  for (const k in o) if (typeof o[k] === 'bigint') o[k] = Number(o[k]);
  return o;
});
async function run(sql, ...params) {
  if (!params.length) return conn.query(sql);
  const st = await conn.prepare(sql);
  try { return await st.query(...params); } finally { await st.close(); }
}
async function putObat(m) {
  const vals = COLS.map(k => m[k] ?? null);
  const ph = COLS.map(k => k === 'beli' || k === 'exp' ? 'TRY_CAST(? AS DATE)' : '?').join(',');
  vals[COLS.indexOf('beli')] = m.beli || '';
  vals[COLS.indexOf('exp')] = m.exp || '';
  await run(`INSERT OR REPLACE INTO obat (${COLS.join(',')}) VALUES (${ph})`, ...vals);
}
async function putLog(l) {
  await run('INSERT OR REPLACE INTO pemakaian VALUES (?,?,?,?,?)', l.id, l.obat_id, l.t, l.n, l.catatan || '');
}
async function load() {
  const ob = rows(await conn.query(`SELECT * REPLACE (strftime(beli,'%Y-%m-%d') AS beli, strftime(exp,'%Y-%m-%d') AS exp) FROM obat`));
  const lg = rows(await conn.query('SELECT * FROM pemakaian ORDER BY t'));
  const by = {};
  for (const l of lg) (by[l.obat_id] ||= []).push(l);
  meds = ob.map(m => ({ ...m, log: by[m.id] || [] }));
}
async function dumpAll() {
  await load();
  return { versi: 1, obat: meds.map(({ log, ...m }) => m), pemakaian: meds.flatMap(m => m.log) };
}
async function restore(data, replace) {
  if (replace) await conn.query('DELETE FROM pemakaian; DELETE FROM obat;');
  for (const m of data.obat || []) await putObat(m);
  for (const l of data.pemakaian || []) await putLog(l);
}

/* ---------- salinan di IndexedDB ---------- */
const idb = (mode, fn) => new Promise((ok, no) => {
  const r = indexedDB.open('kotak-obat', 1);
  r.onupgradeneeded = () => r.result.createObjectStore('kv');
  r.onerror = () => no(r.error);
  r.onsuccess = () => {
    const tx = r.result.transaction('kv', mode), q = fn(tx.objectStore('kv'));
    tx.oncomplete = () => ok(q?.result); tx.onerror = () => no(tx.error);
  };
});
async function persist() {
  try { await idb('readwrite', s => s.put(JSON.stringify(await_dump), 'data')); } catch (e) { toast('Gagal menyimpan ke browser: ' + e.message); }
}
let await_dump = null;
async function commit() {
  await_dump = await dumpAll();
  render(); if (logId) renderLog();
  await persist();
}

/* ---------- status ---------- */
function isLow(m, sisaHari) {
  if (m.stok == null || m.stok <= 0) return false;
  if (sisaHari != null) return sisaHari <= 3;
  if (m.awal) return m.stok / m.awal <= .2;
  return false;
}
function status(m) {
  const d = daysTo(m.exp), perHari = (m.per || 0) * (m.kali || 0);
  const sisaHari = perHari > 0 && m.stok != null ? m.stok / perHari : null;
  const s = { sisaHari, tags: [], lvl: '' };
  if (d != null && d < 0) { s.tags.push(['x', 'Kedaluwarsa ' + Math.abs(d) + ' hari lalu']); s.lvl = 'x'; }
  else if (d != null && d <= 30) { s.tags.push(['w', d === 0 ? 'Kedaluwarsa hari ini' : 'Kedaluwarsa ' + d + ' hari lagi']); s.lvl = 'w'; }
  else if (d != null && d <= 90) s.tags.push(['', 'Kedaluwarsa ±' + Math.round(d / 30) + ' bln lagi']);
  if (m.stok != null && m.stok <= 0) { s.tags.push(['x', 'Stok habis']); s.lvl = 'x'; }
  else if (isLow(m, sisaHari)) { s.tags.push(['w', 'Stok menipis']); if (!s.lvl) s.lvl = 'w'; }
  if (m.resep) s.tags.push(['', 'Obat resep']);
  if (!s.tags.length) s.tags.push(['ok', 'Aman']);
  return s;
}
const cat = {
  all: ['Semua obat', () => true],
  exp: ['Sudah kedaluwarsa', m => { const d = daysTo(m.exp); return d != null && d < 0; }],
  soon: ['Kedaluwarsa ≤ 30 hari', m => { const d = daysTo(m.exp); return d != null && d >= 0 && d <= 30; }],
  low: ['Stok menipis / habis', m => m.stok != null && (m.stok <= 0 || isLow(m, status(m).sisaHari))],
};

/* ---------- render ---------- */
function render() {
  $('stats').innerHTML = Object.entries(cat).map(([k, [lab, fn]]) => {
    const n = meds.filter(fn).length;
    return `<button class="stat${k === 'exp' && n ? ' key' : ''}${filter === k ? ' on' : ''}" data-f="${k}"><b>${n}</b><span>${lab}</span></button>`;
  }).join('');
  const q = $('q').value.trim().toLowerCase();
  const list = meds.filter(cat[filter][1]).filter(m => !q || [m.nama, m.zat, m.zat2, m.zat3, m.zat4, m.produsen, m.untuk, m.siapa, m.simpan, m.catatan, m.bentuk].join(' ').toLowerCase().includes(q));
  const so = $('sort').value;
  list.sort((a, b) => so === 'nama' ? (a.nama || '').localeCompare(b.nama || '', 'id')
    : so === 'stok' ? (a.stok ?? 1e9) - (b.stok ?? 1e9)
    : so === 'beli' ? (b.beli || '').localeCompare(a.beli || '')
    : (a.exp || '9999').localeCompare(b.exp || '9999'));
  if (!meds.length) { $('grid').innerHTML = `<div class="empty"><h2>Belum ada obat</h2><p>Tambahkan obat pertama: nama, dosis, stok, dan tanggal kedaluwarsanya.</p><button class="pri" data-add>+ Tambah obat</button></div>`; return; }
  if (!list.length) { $('grid').innerHTML = `<div class="empty"><h2>Tidak ada yang cocok</h2><p>Coba kata kunci atau filter lain.</p></div>`; return; }
  $('grid').innerHTML = `<table><thead><tr><th>Nama obat</th><th>Kedaluwarsa</th><th class="num">Jumlah</th></tr></thead><tbody>${list.map(m => {
    const s = status(m), id = esc(m.id), b = c => `<button data-open="${id}">${c}</button>`;
    return `<tr class="${s.lvl}"><td class="nm">${b(esc(m.nama))}</td><td class="dt">${b(fmtD(m.exp))}</td><td class="num">${b(`${fmtN(m.stok)} <span style="color:var(--mut);font-weight:400">${esc(m.satuan || '')}</span>`)}</td></tr>`;
  }).join('')}</tbody></table>`;
  if (detId) renderDet();
}

function card(m) {
    const s = status(m), pct = m.awal ? Math.max(0, Math.min(100, m.stok / m.awal * 100)) : null;
    const last = (m.log || []).filter(l => l.n > 0).slice(-1)[0];
    const id = esc(m.id);
    return `<article class="med ${s.lvl}">
   <div class="mh"><div>${(() => { const k = kand(m); return k.length > 1
      ? `<div class="z">${esc(k.map(x => [x.z, x.d != null ? fmtMg(x.d) : ''].filter(Boolean).join(' ')).join(' + '))}${m.bentuk ? ' · ' + esc(m.bentuk) : ''}</div>`
      : `<div class="z">${esc([m.zat, m.dosis != null ? fmtMg(m.dosis) : '', m.bentuk].filter(Boolean).join(' · '))}</div>`; })()}<div class="pt">${m.produsen ? esc(m.produsen) : '<span class="none">PT pembuat belum diisi</span>'}</div></div></div>
   <div class="tags">${s.tags.map(([c, t]) => `<span class="tag ${c}">${esc(t)}</span>`).join('')}</div>
   <div class="kv">
    <div><small>Stok</small><strong>${fmtN(m.stok)}</strong> <small style="display:inline">${esc(m.satuan || '')}</small></div>
    <div><small>Kedaluwarsa</small><strong style="font-size:15px">${fmtD(m.exp)}</strong></div>
    <div><small>Dibeli</small><strong style="font-size:15px">${fmtD(m.beli)}</strong></div>
   </div>
   ${pct != null ? `<div class="meter" title="${Math.round(pct)}% dari stok awal"><i style="width:${pct}%"></i></div>` : ''}
   <p class="note">${esc([m.kali ? `${fmtN(m.per || 1)} ${m.satuan || ''} × ${fmtN(m.kali)}/hari` : '', m.aturan, s.sisaHari != null ? `cukup ±${Math.floor(s.sisaHari)} hari` : '', m.harga ? 'Rp ' + fmtN(m.harga) : ''].filter(Boolean).join(' · '))}</p>
   ${m.untuk || m.siapa || m.simpan ? `<p class="note">${esc([m.untuk && 'Untuk: ' + m.untuk, m.siapa && 'Pemakai: ' + m.siapa, m.simpan && 'Simpan: ' + m.simpan].filter(Boolean).join(' · '))}</p>` : ''}
   ${m.catatan ? `<p class="note">${esc(m.catatan)}</p>` : ''}
   ${last ? `<p class="note">Terakhir dipakai ${esc(new Date(last.t).toLocaleString('id-ID', { day: 'numeric', month: 'short', hour: '2-digit', minute: '2-digit' }))}</p>` : ''}
   <div class="acts"><button class="pri sm" data-use="${id}">Pakai ${fmtN(m.per || 1)}</button><button class="sm" data-log="${id}">Riwayat</button><button class="sm" data-edit="${id}">Ubah</button></div>
  </article>`;
}
let detId = null;
function renderDet() {
  const m = meds.find(x => x.id === detId);
  if (!m) { detId = null; $('dDet').close(); return; }
  $('detTitle').textContent = m.nama;
  $('detBody').innerHTML = card(m);
}

/* ---------- form ---------- */
const F = { nama: 'fNama', zat: 'fZat', dosis: 'fDosis', bentuk: 'fBentuk', satuan: 'fSatuan', stok: 'fStok', awal: 'fAwal', per: 'fPer', kali: 'fKali', beli: 'fBeli', exp: 'fExp', untuk: 'fUntuk', aturan: 'fAturan', resep: 'fResep', siapa: 'fSiapa', simpan: 'fSimpan', harga: 'fHarga', catatan: 'fCatatan', produsen: 'fProdusen', zat2: 'fZat2', dosis2: 'fDosis2', zat3: 'fZat3', dosis3: 'fDosis3', zat4: 'fZat4', dosis4: 'fDosis4' };
const NUMS = ['dosis', 'dosis2', 'dosis3', 'dosis4', 'stok', 'awal', 'per', 'kali', 'harga'];
function openForm(id) {
  if (!conn) return toast('Database masih dimuat…');
  editId = id;
  $('ptList').innerHTML = [...new Set(meds.map(m => m.produsen).filter(Boolean))].sort().map(p => `<option value="${esc(p)}">`).join('');
  const m = meds.find(x => x.id === id) || { bentuk: 'Tablet', satuan: 'tablet', per: 1, beli: todayStr() };
  for (const [k, i] of Object.entries(F)) $(i).value = NUMS.includes(k) ? numStr(m[k]) : m[k] ?? '';
  document.querySelectorAll('.krow').forEach(r => { const n = +r.dataset.k; r.hidden = n > 1 && !(m[KN[n - 1][0]] || m[KN[n - 1][1]] != null); });
  kBtn();
  $('zatList').innerHTML = [...new Set(meds.flatMap(x => kand(x).map(k => k.z)).filter(Boolean))].sort().map(z => `<option value="${esc(z)}">`).join('');
  $('dTitle').textContent = id ? 'Ubah obat' : 'Tambah obat';
  $('bDel').hidden = !id;
  $('dlg').showModal(); $('fNama').focus();
}
$('form').addEventListener('submit', async e => {
  e.preventDefault();
  const old = meds.find(x => x.id === editId);
  const m = { ...(old || { id: uid(), dibuat: Date.now() }) };
  delete m.log;
  for (const [k, i] of Object.entries(F)) m[k] = NUMS.includes(k) ? num($(i).value) : $(i).value.trim();
  if (m.awal == null && m.stok != null && !old) m.awal = m.stok;
  const ks = kand(m);
  KN.forEach(([z, d], i) => { m[z] = ks[i]?.z || ''; m[d] = ks[i]?.d != null ? Math.round(ks[i].d * 10) / 10 : null; });
  m.diubah = Date.now();
  $('dlg').close();
  await putObat(m); await commit();
  toast(old ? 'Perubahan disimpan' : 'Obat ditambahkan');
});
$('bDel').addEventListener('click', async () => {
  const m = meds.find(x => x.id === editId); if (!m) return;
  $('dlg').close();
  const logs = m.log;
  await run('DELETE FROM pemakaian WHERE obat_id = ?', m.id);
  await run('DELETE FROM obat WHERE id = ?', m.id);
  await commit();
  toast(m.nama + ' dihapus', async () => { const { log, ...o } = m; await putObat(o); for (const l of logs) await putLog(l); await commit(); });
});

const kBtn = () => { $('kAdd').hidden = ![...document.querySelectorAll('.krow')].some(r => r.hidden); };
$('kAdd').addEventListener('click', () => {
  const r = [...document.querySelectorAll('.krow')].find(r => r.hidden);
  if (r) { r.hidden = false; r.querySelector('input').focus(); }
  kBtn();
});
document.addEventListener('click', e => {
  const b = e.target.closest('[data-krm]'); if (!b) return;
  const r = b.closest('.krow'); r.hidden = true;
  r.querySelectorAll('input').forEach(i => i.value = '');
  kBtn();
});

/* ---------- pemakaian ---------- */
async function use(id, n, note) {
  const m = meds.find(x => x.id === id); if (!m) return;
  n = typeof n === 'number' ? n : num(n) || 0;
  const { log, ...before } = m;
  const c = { ...before, stok: Math.max(0, (m.stok || 0) - n), diubah: Date.now() };
  if (n < 0 && c.stok > (c.awal || 0)) c.awal = c.stok;
  const l = { id: uid(), obat_id: id, t: Date.now(), n, catatan: note || '' };
  await putObat(c); await putLog(l); await commit();
  toast(n >= 0 ? `${m.nama}: −${fmtN(n)} ${m.satuan || ''}` : `${m.nama}: +${fmtN(-n)} ${m.satuan || ''}`,
    async () => { await putObat(before); await run('DELETE FROM pemakaian WHERE id = ?', l.id); await commit(); });
}
function renderLog() {
  const m = meds.find(x => x.id === logId); if (!m) return;
  $('lTitle').textContent = 'Riwayat · ' + m.nama;
  const l = [...(m.log || [])].reverse();
  $('lList').innerHTML = l.length ? l.map(x => `<li><div>${x.n >= 0 ? 'Dipakai ' + fmtN(x.n) : 'Stok ditambah ' + fmtN(-x.n)} ${esc(m.satuan || '')}${x.catatan ? ` <span>— ${esc(x.catatan)}</span>` : ''}</div><span>${esc(new Date(x.t).toLocaleString('id-ID', { day: 'numeric', month: 'short', year: 'numeric', hour: '2-digit', minute: '2-digit' }))}</span></li>`).join('')
    : '<li><span>Belum ada catatan pemakaian.</span></li>';
}
$('lAdd').addEventListener('click', () => { use(logId, $('lJml').value, $('lCat').value.trim()); $('lCat').value = ''; });
$('lRestock').addEventListener('click', () => { use(logId, -(num($('lJml').value) || 0), $('lCat').value.trim() || 'beli lagi'); $('lCat').value = ''; });

/* ---------- events ---------- */
document.addEventListener('click', e => {
  const t = e.target.closest('button'); if (!t) return;
  if (t.dataset.f) { filter = filter === t.dataset.f ? 'all' : t.dataset.f; render(); }
  else if (t.dataset.use) { const m = meds.find(x => x.id === t.dataset.use); if (m) use(m.id, m.per || 1); }
  else if (t.dataset.open) { detId = t.dataset.open; renderDet(); $('dDet').showModal(); }
  else if (t.dataset.edit) { $('dDet').close(); openForm(t.dataset.edit); }
  else if (t.dataset.log) { $('dDet').close(); logId = t.dataset.log; const m = meds.find(x => x.id === logId); $('lJml').value = numStr(m?.per || 1); renderLog(); $('dLog').showModal(); }
  else if ('add' in t.dataset) openForm(null);
  else if ('close' in t.dataset) t.closest('dialog').close();
});
$('bAdd').addEventListener('click', () => openForm(null));
$('q').addEventListener('input', render);
$('sort').addEventListener('change', render);
$('dLog').addEventListener('close', () => { logId = null; });
$('dDet').addEventListener('close', () => { detId = null; });

function toast(msg, undo) {
  $('tMsg').textContent = msg; undoFn = undo || null; $('tUndo').hidden = !undo;
  $('toast').classList.add('show'); clearTimeout(tTimer);
  tTimer = setTimeout(() => $('toast').classList.remove('show'), 6000);
}
$('tUndo').addEventListener('click', () => { const f = undoFn; undoFn = null; $('toast').classList.remove('show'); f?.(); });

/* ---------- unduh / cadangan / SQL ---------- */
function download(name, text, type) {
  const a = document.createElement('a');
  a.href = URL.createObjectURL(new Blob([text], { type }));
  a.download = name; a.click();
  setTimeout(() => URL.revokeObjectURL(a.href), 1000);
}
const csvOf = list => {
  if (!list.length) return '';
  const cols = Object.keys(list[0]);
  const q = v => { v = String(v ?? ''); return /[",\n;]/.test(v) ? '"' + v.replace(/"/g, '""') + '"' : v; };
  return [cols.join(','), ...list.map(r => cols.map(c => q(r[c])).join(','))].join('\n');
};
$('bCsv').addEventListener('click', () => {
  download('obat-' + todayStr() + '.csv', csvOf(meds.map(({ log, dibuat, diubah, ...m }) => m)), 'text/csv');
});
$('bBak').addEventListener('click', async () => {
  if (!conn) return;
  download('kotak-obat-cadangan-' + todayStr() + '.json', JSON.stringify(await dumpAll(), null, 1), 'application/json');
  toast('Cadangan diunduh');
});
$('fileIn').addEventListener('change', async e => {
  const f = e.target.files[0]; e.target.value = '';
  if (!f || !conn) return;
  try {
    const data = JSON.parse(await f.text());
    if (!Array.isArray(data.obat)) throw new Error('bukan file cadangan Kotak obat');
    const before = await dumpAll();
    await restore(data, true); await commit();
    toast(`Dipulihkan: ${data.obat.length} obat`, async () => { await restore(before, true); await commit(); });
  } catch (err) { toast('Gagal memulihkan: ' + err.message); }
});
$('sqlRun').addEventListener('click', async () => {
  if (!conn) return toast('Database masih dimuat…');
  const out = $('sqlOut');
  try {
    const r = rows(await conn.query($('sqlIn').value));
    if (!r.length) out.innerHTML = '<p class="note">Selesai, tidak ada baris.</p>';
    else {
      const cols = Object.keys(r[0]);
      const cell = v => v instanceof Date ? v.toISOString().slice(0, 10) : typeof v === 'number' && Math.abs(v) > 1e11 ? (v % 864e5 === 0 ? new Date(v).toISOString().slice(0, 10) : new Date(v).toLocaleString('id-ID')) : v;
      out.innerHTML = `<table><thead><tr>${cols.map(c => `<th>${esc(c)}</th>`).join('')}</tr></thead><tbody>${r.slice(0, 500).map(x => `<tr>${cols.map(c => `<td>${esc(cell(x[c]))}</td>`).join('')}</tr>`).join('')}</tbody></table>`;
    }
    if (!/^\s*(select|with|describe|show|pragma|summarize)/i.test($('sqlIn').value)) await commit();
  } catch (err) { out.innerHTML = `<p class="note" style="color:var(--red)">${esc(err.message)}</p>`; }
});

/* ---------- boot ---------- */
function banner(t) { $('banner').hidden = !t; $('banner').textContent = t || ''; }
banner('Memuat DuckDB…');
try {
  await initDb();
  const saved = await idb('readonly', s => s.get('data')).catch(() => null);
  if (saved) await restore(JSON.parse(saved), false);
  await load(); render();
  navigator.storage?.persist?.();
  banner('Data tersimpan di browser ini saja (DuckDB + IndexedDB). Rutin klik "Cadangkan" supaya punya salinan.');
} catch (err) {
  banner('Gagal memuat DuckDB: ' + err.message);
  $('grid').innerHTML = '<div class="empty"><h2>Database gagal dimuat</h2><p>Periksa koneksi internet, lalu muat ulang halaman.</p></div>';
}
