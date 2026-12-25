const Redis = require('ioredis');
const KEY = 'o2o-data';
const CHUNK = 250000; // ตัวอักษรต่อชิ้น (กันเกินขีดจำกัดขนาดคำสั่งของ Redis ฟรี)
const DATE = /^\d{4}-\d{2}-\d{2}$/;
const SID = /^\d{6,16}$/;

async function setBig(r, key, val) {
  const parts = [];
  for (let i = 0; i < val.length; i += CHUNK) parts.push(val.slice(i, i + CHUNK));
  const old = parseInt(await r.get(key + ':n'), 10) || 0;
  for (let i = 0; i < parts.length; i++) await r.set(key + ':' + i, parts[i]);
  await r.set(key + ':n', String(parts.length));
  for (let i = parts.length; i < old; i++) await r.del(key + ':' + i);
  await r.del(key);
  return parts.length;
}

async function delBig(r, key) {
  const n = parseInt(await r.get(key + ':n'), 10) || 0;
  for (let i = 0; i < n; i++) await r.del(key + ':' + i);
  await r.del(key + ':n');
  await r.del(key);
}

async function getBig(r, key) {
  const n = parseInt(await r.get(key + ':n'), 10) || 0;
  if (n > 0) {
    const keys = [];
    for (let i = 0; i < n; i++) keys.push(key + ':' + i);
    const got = await r.mget(keys);
    return got.every((x) => x != null) ? got.join('') : null;
  }
  return await r.get(key);
}

// แจ้งงาน / จัดงาน: เก็บแยกทีละงานใน hash o2o-job (คนแจ้งไม่ต้องใส่รหัส / จัดคน แก้ไข ลบ ต้องใส่รหัส)
const VCODE = 'o2o-vcode';
const vtok = (c) => require('crypto').createHmac('sha256', String(process.env.UPLOAD_PASSWORD)).update('view:' + String(c).toLowerCase()).digest('hex');
const JOB = 'o2o-job';
const JID = /^[\w-]{4,20}$/;
const JTYPE = ['reefer', 'repair', 'move', 'other', 'gm'];
const JST = ['รอจัดคน', 'มอบหมายแล้ว', 'กำลังทำ', 'เสร็จแล้ว', 'ยกเลิก', 'ไม่รับงาน'];
const JTXT = ['temp', 'deg', 'from', 'to', 'goods', 'qty', 'serial', 'bill', 'symptom', 'warranty', 'title', 'why', 'budget', 'urgent', 'detail', 'by', 'dept', 'tel'];
function jobClean(x, full) {
  const o = {};
  if (!x || typeof x !== 'object') return o;
  JTXT.forEach((k) => { if (x[k] != null) o[k] = String(x[k]).slice(0, 1000); });
  if (JTYPE.includes(x.type)) o.type = x.type;
  if (DATE.test(String(x.date || ''))) o.date = String(x.date);
  ['start', 'end'].forEach((k) => { if (x[k] != null) o[k] = /^\d{2}:\d{2}$/.test(String(x[k])) ? String(x[k]) : ''; });
  if (full) {
    ['car', 'memo', 'reason'].forEach((k) => { if (x[k] != null) o[k] = String(x[k]).slice(0, 300); });
    if (JST.includes(x.status)) o.status = x.status;
    if (Array.isArray(x.who)) o.who = x.who.slice(0, 30).map((w) => ({ c: String((w && w.c) || '').slice(0, 80), n: String((w && w.n) || '').slice(0, 80) })).filter((w) => w.c && w.n);
  }
  return o;
}

// ติดตามงานประจำวัน: ผู้ที่ไม่ได้ใส่รหัสดูได้ แต่ซ่อนชื่อ เบอร์ เลขสมาชิก และหมายเหตุของลูกค้า
const DT_READ = new Set(['daily', 'ontime', 'oos', 'prodrt', 'drv', 'load', 'ptk', 'odsz', 'otr']);
const HID = 'ลูกค้า (ซ่อนชื่อ)';
function hideCust(x) {
  if (Array.isArray(x)) { x.forEach(hideCust); return x; }
  if (!x || typeof x !== 'object') return x;
  for (const k of Object.keys(x)) {
    const v = x[k];
    if ((k === 'cn' || k === 'ph' || k === 'mc' || k === 'vf') && v && typeof v === 'object') { delete x[k]; continue; }
    if (k === 'cust' && v) { x[k] = HID; continue; }
    if (k === 'tel' || k === 'rm' || k === 'rem' || k === 'rk') { x[k] = ''; continue; }
    if ((k === 'pd' || k === 'cc') && Array.isArray(v)) { v.forEach((p) => { if (p && typeof p === 'object' && p.c) p.c = HID; }); }
    if (k === 'so' && v && Array.isArray(v.r)) { v.r.forEach((p) => { if (Array.isArray(p) && p[4]) p[4] = HID; }); }
    hideCust(v);
  }
  return x;
}
function maskDt(k, text) {
  const j = JSON.parse(text);
  if (k === 'oos') { // ชื่อ/เบอร์อยู่ใน names และ info[0]
    j.names = {};
    if (j.info) for (const o of Object.keys(j.info)) if (Array.isArray(j.info[o])) j.info[o][0] = '';
  }
  hideCust(j);
  j.masked = true;
  return JSON.stringify(j);
}

module.exports = async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  let url = process.env.REDIS_URL;
  if (!url) {
    return res.status(500).json({ error: 'ยังไม่ได้เชื่อมฐานข้อมูล Redis (ไม่พบตัวแปร REDIS_URL)' });
  }
  if (/upstash\.io/.test(url)) url = url.replace(/^redis:/, 'rediss:');
  const r = new Redis(url, { maxRetriesPerRequest: 2, connectTimeout: 8000 });
  const q = req.query || {};
  try {
    if (req.method === 'POST') {
      const b = typeof req.body === 'string' ? JSON.parse(req.body) : req.body || {};
      if (q.k === 'job' && b.add) {
        const j = jobClean(b.add, false);
        if (!j.type || !j.date || !j.start || !j.by) return res.status(400).json({ error: 'ข้อมูลใบแจ้งไม่ครบ' });
        // กันส่งรัว: ไม่เกิน 60 ใบต่อ 10 นาทีต่อเครือข่าย
        const rk = 'o2o-jobrl:' + String(req.headers['x-forwarded-for'] || '').split(',')[0].trim();
        const n = await r.incr(rk);
        if (n === 1) await r.expire(rk, 600);
        if (n > 60) return res.status(429).json({ error: 'ส่งถี่เกินไป รอสักครู่แล้วลองใหม่' });
        if ((await r.hlen(JOB)) >= 5000) return res.status(507).json({ error: 'ใบแจ้งเต็ม 5,000 ใบ กรุณาแจ้งผู้ดูแลให้ลบงานเก่า' });
        // เลขที่งาน: ปีเดือน-ลำดับ (เวลาไทย) เช่น 2612-0001 รันใหม่ทุกเดือน ลบแล้วไม่ใช้เลขซ้ำ
        const ym = new Date(Date.now() + 7 * 3600000).toISOString().slice(2, 7).replace('-', '');
        const job = Object.assign(j, { status: JST[0], who: [], created: new Date().toISOString() });
        do {
          job.id = ym + '-' + String(await r.incr('o2o-jobno:' + ym)).padStart(4, '0');
        } while (!(await r.hsetnx(JOB, job.id, JSON.stringify(job))));
        return res.status(200).json({ ok: true, job });
      }
      if (!process.env.UPLOAD_PASSWORD || b.password !== process.env.UPLOAD_PASSWORD) {
        return res.status(401).json({ error: 'รหัสผ่านไม่ถูกต้อง' });
      }
      const updatedAt = new Date().toISOString();
      if (q.k === 'vcode') {
        const c = String(b.code || '').trim();
        if (c && (c.length < 6 || c.length > 40)) return res.status(400).json({ error: 'code ต้องยาว 6–40 ตัว' });
        if (c && c === process.env.UPLOAD_PASSWORD) return res.status(400).json({ error: 'ห้ามใช้ซ้ำกับรหัส Operation' });
        if (c) await r.set(VCODE, c); else await r.del(VCODE);
        return res.status(200).json({ ok: true, code: c });
      }
      if (q.k === 'job') {
        const id = String(b.upd || b.del || (b.put && b.put.id) || '');
        if (!JID.test(id)) return res.status(400).json({ error: 'ไม่พบเลขที่ใบแจ้ง' });
        if (b.del) { await r.hdel(JOB, id); return res.status(200).json({ ok: true, deleted: true, job: { id } }); }
        const old = b.upd ? JSON.parse((await r.hget(JOB, id)) || 'null') : { id, created: String(b.put.created || updatedAt).slice(0, 30) };
        if (!old) return res.status(404).json({ error: 'งานนี้ถูกลบไปแล้ว' });
        const job = Object.assign(old, jobClean(b.upd ? b.set : b.put, true), { updatedAt });
        if (job.status === 'ไม่รับงาน' && !String(job.reason || '').trim()) return res.status(400).json({ error: 'กรุณาใส่เหตุผลที่ไม่รับงาน' });
        if (job.status !== 'ไม่รับงาน') delete job.reason;
        await r.hset(JOB, id, JSON.stringify(job));
        return res.status(200).json({ ok: true, job });
      }
      if (q.k === 'oos') {
        // OOS Export (Close by CN): เก็บชุดเดียว อัปโหลดใหม่ = แทนที่ทั้งหมด
        if (!Array.isArray(b.rows)) return res.status(400).json({ error: 'ไม่พบข้อมูล OOS' });
        await setBig(r, 'o2o-o', JSON.stringify({ updatedAt, fileName: String(b.fileName || ''), snap: String(b.snap || ''), rows: b.rows, names: b.names && typeof b.names === 'object' ? b.names : {}, info: b.info && typeof b.info === 'object' ? b.info : {} }));
        return res.status(200).json({ ok: true, updatedAt, n: b.rows.length });
      }
      if (q.k === 'drv') {
        // Productivity คนขับ: สะสมแยกตามวันส่งจริง รวมตามเลขออเดอร์ (ไฟล์ Realtime ไม่ทับข้อมูลเดิม) เก็บ 62 วัน
        let cur = {};
        try { const v = await getBig(r, 'o2o-v'); if (v) cur = JSON.parse(v).days || {}; } catch (e) { cur = {}; }
        if (b.all === true || Array.isArray(b.del)) {
          if (b.all === true) cur = {}; else b.del.forEach((d) => { delete cur[String(d)]; });
          if (!Object.keys(cur).length) await delBig(r, 'o2o-v');
          else await setBig(r, 'o2o-v', JSON.stringify({ updatedAt, fileName: '', days: cur }));
          return res.status(200).json({ ok: true, updatedAt, n: Object.keys(cur).length });
        }
        if (!b.days || typeof b.days !== 'object') return res.status(400).json({ error: 'ไม่พบข้อมูลคนขับ' });
        for (const d of Object.keys(b.days)) {
          if (!DATE.test(d) || !b.days[d] || typeof b.days[d] !== 'object') continue;
          const m = cur[d] || (cur[d] = {});
          for (const od of Object.keys(b.days[d]).slice(0, 3000)) {
            const a = b.days[d][od];
            if (Array.isArray(a)) m[String(od).slice(0, 40)] = a.slice(0, 4);
          }
        }
        const keep = Object.keys(cur).sort().slice(-62), out = {};
        keep.forEach(k => { out[k] = cur[k]; });
        await setBig(r, 'o2o-v', JSON.stringify({ updatedAt, fileName: String(b.fileName || ''), days: out }));
        return res.status(200).json({ ok: true, updatedAt, n: keep.length });
      }
      if (q.k === 'prod' || q.k === 'prodrt') {
        const PK = q.k === 'prodrt' ? 'o2o-pr' : 'o2o-p';
        // Productivity รายบุคคล (ไม่มีคอลัมน์เงิน): รวมตามวันที่ เก็บ 62 วันล่าสุด
        let cur = {};
        try { const v = await getBig(r, PK); if (v) cur = JSON.parse(v).days || {}; } catch (e) { cur = {}; }
        if (b.all === true || Array.isArray(b.del)) {
          if (b.all === true) cur = {}; else b.del.forEach(d => { delete cur[String(d)]; });
          if (!Object.keys(cur).length) await delBig(r, PK);
          else await setBig(r, PK, JSON.stringify({ updatedAt, fileName: '', days: cur }));
          return res.status(200).json({ ok: true, updatedAt, n: Object.keys(cur).length });
        }
        if (!b.days || typeof b.days !== 'object') return res.status(400).json({ error: 'ไม่พบข้อมูล Productivity' });
        if (b.replace === true) cur = {};
        for (const d of Object.keys(b.days)) {
          if (!DATE.test(d) || !Array.isArray(b.days[d])) continue;
          const nw = b.days[d].slice(0, 500).map(a => Array.isArray(a) ? a.slice(0, 12) : []);
          cur[d] = nw;
        }
        const keep = Object.keys(cur).sort().slice(-62), out = {};
        keep.forEach(k => { out[k] = cur[k]; });
        await setBig(r, PK, JSON.stringify({ updatedAt, fileName: String(b.fileName || ''), days: out }));
        return res.status(200).json({ ok: true, updatedAt, n: keep.length });
      }
      if (q.k === 'daily' || q.k === 'ontime') {
        const P = q.k === 'ontime' ? 'o2o-x' : 'o2o-d';
        // ยอดขายประจำวัน (daily) / On-time OrderExport (ontime) แยกที่เก็บกัน: เก็บทีละวัน (days = { 'YYYY-MM-DD': { S, out?, ox?, fx? } })
        // ลบวัน: del = ['YYYY-MM-DD', ...] หรือ all = true (ลบทั้งชุด)
        if (b.all === true || Array.isArray(b.del)) {
          const dl = b.all === true ? await r.smembers(P + ':idx') : b.del.map(String).filter((x) => DATE.test(x));
          for (const od of dl) {
            await delBig(r, P + ':' + od);
            await r.del(P + ':m:' + od);
            await r.srem(P + ':idx', od);
          }
          return res.status(200).json({ ok: true, updatedAt, deleted: dl });
        }
        if (!b.days || typeof b.days !== 'object') return res.status(400).json({ error: 'ไม่พบข้อมูลรายวัน' });
        // อัปโหลดไฟล์ใหม่ = รวมเข้ากับข้อมูลเดิมตามวัน (วันซ้ำ: เก็บชุดที่มีออเดอร์มากกว่า ไม่ให้ไฟล์ที่ยังไม่ครบมาทับของที่ครบแล้ว)
        // replace=true: ลบข้อมูลเก่าทั้งหมดก่อน (ไม่ใช้ในหน้ารายงานตอนนี้)
        if (b.replace === true && b.add !== true) {
          for (const od of await r.smembers(P + ':idx')) {
            await delBig(r, P + ':' + od);
            await r.del(P + ':m:' + od);
            await r.srem(P + ':idx', od);
          }
        }
        const saved = [], skipped = [];
        for (const d of Object.keys(b.days)) {
          if (!DATE.test(d)) continue;
          const rec = b.days[d] || {};
          const S = rec.S || {};
          if (b.replace !== true) {
            try {
              const em = JSON.parse(await r.get(P + ':m:' + d) || 'null');
              if (em && Number(em.o) > Number(S.o || 0)) { skipped.push(d); continue; }
            } catch (e) { /* ไม่มีข้อมูลเดิม */ }
          }
          await setBig(r, P + ':' + d, JSON.stringify({ updatedAt, fileName: String(b.fileName || ''), S, out: rec.out, ox: rec.ox, fx: rec.fx }));
          const pdl = Array.isArray(S.pd) ? S.pd : [];
          let pv = 0;
          for (const x of pdl) pv += Number(x && x.ou) || 0;
          await r.set(P + ':m:' + d, JSON.stringify({ d, o: S.o || 0, cm: S.cm || 0, cx: S.cx || 0, sales: S.sales || 0, col: S.col || 0, pn: pdl.length, pv: Math.round(pv), updatedAt, fileName: String(b.fileName || ''), names: !!rec.out }));
          await r.sadd(P + ':idx', d);
          saved.push(d);
        }
        // เก็บย้อนหลังสูงสุด 62 วัน: ตัดวันเก่าที่เกินออก
        const all = (await r.smembers(P + ':idx')).sort();
        for (const od of all.slice(0, Math.max(0, all.length - 62))) {
          await delBig(r, P + ':' + od);
          await r.del(P + ':m:' + od);
          await r.srem(P + ':idx', od);
        }
        return res.status(200).json({ ok: true, updatedAt, days: saved, skipped });
      }
      if (q.k === 'load') {
        // Loading result (iWMS): สรุปต่อวันจัดส่ง ต่อ Loader = [ชื่อ, จำนวนออเดอร์, เวลาแรก, เวลาสุดท้าย] เก็บ 62 วัน
        let cur = {};
        try { const v = await getBig(r, 'o2o-l'); if (v) cur = JSON.parse(v).days || {}; } catch (e) { cur = {}; }
        if (!b.days || typeof b.days !== 'object') return res.status(400).json({ error: 'ไม่พบข้อมูล Loading' });
        for (const k of Object.keys(b.days)) {
          if (!DATE.test(k) || !b.days[k] || typeof b.days[k] !== 'object') continue;
          const m = {};
          for (const id of Object.keys(b.days[k]).slice(0, 500)) { const a = b.days[k][id]; if (Array.isArray(a)) m[String(id).slice(0, 20)] = a.slice(0, 4); }
          cur[k] = m;
        }
        const keep = Object.keys(cur).sort().slice(-62), out = {};
        keep.forEach((k) => { out[k] = cur[k]; });
        await setBig(r, 'o2o-l', JSON.stringify({ updatedAt, fileName: String(b.fileName || ''), days: out }));
        return res.status(200).json({ ok: true, updatedAt, n: keep.length });
      }
      if (q.k === 'vip') {
        // รายชื่อลูกค้า VIP + ข้อความกำกับ ใช้ร่วมกันทุกเครื่อง
        if (!Array.isArray(b.list)) return res.status(400).json({ error: 'ไม่พบรายชื่อ' });
        const list = b.list.slice(0, 500).map((x) => ({ k: String((x && x.k) || '').slice(0, 120), n: String((x && x.n) || '').slice(0, 200) })).filter((x) => x.k);
        await r.set('o2o-vip', JSON.stringify({ list, updatedAt }));
        return res.status(200).json({ ok: true, updatedAt, n: list.length });
      }
      if (q.k === 'ptk') {
        // สถานะงานจัดรายออเดอร์จาก pick-task (ชุดล่าสุดชุดเดียว)
        if (!b.m || typeof b.m !== 'object') return res.status(400).json({ error: 'ไม่พบข้อมูล pick-task' });
        await setBig(r, 'o2o-pt', JSON.stringify({ updatedAt, fileName: String(b.fileName || ''), m: b.m, fit: b.fit && typeof b.fit === 'object' ? b.fit : null }));
        return res.status(200).json({ ok: true, updatedAt, n: Object.keys(b.m).length });
      }
      if (q.k === 'odsz') {
        // ขนาดออเดอร์จาก OrderDetailExport: { order: [บรรทัด, MU, จำนวนแผนก] } รวมกับของเดิม เก็บล่าสุด 8000 ออเดอร์
        if (!b.m || typeof b.m !== 'object') return res.status(400).json({ error: 'ไม่พบข้อมูลขนาดออเดอร์' });
        let cur = {};
        try { const v = await getBig(r, 'o2o-z'); if (v) cur = JSON.parse(v).m || {}; } catch (e) { cur = {}; }
        Object.keys(b.m).forEach((k) => { delete cur[k]; cur[k] = b.m[k]; });
        const ks = Object.keys(cur); if (ks.length > 8000) ks.slice(0, ks.length - 8000).forEach((k) => { delete cur[k]; });
        await setBig(r, 'o2o-z', JSON.stringify({ updatedAt, fileName: String(b.fileName || ''), m: cur }));
        return res.status(200).json({ ok: true, updatedAt, n: Object.keys(cur).length });
      }
      if (q.k === 'staff') {
        // ทะเบียนพนักงาน (เข้าใหม่ / ลาออก) ใช้กับตารางกะ
        if (!Array.isArray(b.list)) return res.status(400).json({ error: 'ไม่พบรายชื่อ' });
        const T = (v, n) => String(v == null ? '' : v).slice(0, n);
        const D = (v) => (/^\d{4}-\d{2}-\d{2}$/.test(String(v || '')) ? String(v) : '');
        const list = b.list.slice(0, 800).map((x) => ({ code: T(x.code, 30).trim(), name: T(x.name, 120), nick: T(x.nick, 60), pos: T(x.pos, 80), thai: x.thai !== false, offDow: Number.isInteger(+x.offDow) ? Math.max(-1, Math.min(6, +x.offDow)) : -1, mobile: T(x.mobile, 30), start: D(x.start), end: D(x.end) })).filter((x) => x.code);
        await setBig(r, 'o2o-staff', JSON.stringify({ list, updatedAt }));
        return res.status(200).json({ ok: true, updatedAt, n: list.length });
      }
      if (q.k === 'otr') {
        // เลข Trip / รถ / อำเภอ รายออเดอร์ จากไฟล์ Daily Sales (order-….csv) เก็บทีละวัน (วันซ้ำ = แทนที่) เก็บ 14 วันล่าสุด
        if (!b.days || typeof b.days !== 'object') return res.status(400).json({ error: 'ไม่พบข้อมูล Trip' });
        let cur = {};
        try { cur = JSON.parse((await getBig(r, 'o2o-tr')) || '{}').days || {}; } catch (e) { cur = {}; }
        for (const d of Object.keys(b.days)) {
          if (!DATE.test(d) || !b.days[d] || typeof b.days[d] !== 'object') continue;
          // เก็บเฉพาะคอลัมน์ที่ใช้: เลข Trip, ทะเบียนรถ, อำเภอ (ไม่เก็บชื่อลูกค้า)
          const m = {};
          for (const o of Object.keys(b.days[d])) {
            const v = b.days[d][o];
            if (Array.isArray(v) && v[0]) m[String(o).slice(0, 30)] = [String(v[0]).slice(0, 40), String(v[1] || '').slice(0, 40), String(v[2] || '').slice(0, 60)];
          }
          cur[d] = m;
        }
        const keep = Object.keys(cur).sort().slice(-14), out = {};
        keep.forEach((d) => { out[d] = cur[d]; });
        await setBig(r, 'o2o-tr', JSON.stringify({ updatedAt, fileName: String(b.fileName || ''), days: out }));
        return res.status(200).json({ ok: true, updatedAt, days: keep });
      }
      if (q.k === 'tpin') {
        // ลำดับ Trip ที่กำหนดเอง (Monitor by Trip) ใช้ร่วมกันทุกเครื่อง
        const v = String(b.v || '').slice(0, 500);
        await r.set('o2o-tp', JSON.stringify({ v, updatedAt }));
        return res.status(200).json({ ok: true, v, updatedAt });
      }
      if (q.k === 'oj') {
        // Order Journey: ข้อมูลชุดเดียว อัปใหม่ = แทนที่ทั้งหมด
        if (b.clear === true) { await delBig(r, 'o2o-j'); return res.status(200).json({ ok: true, updatedAt }); }
        if (!b.data || typeof b.data !== 'object' || !b.data.o) return res.status(400).json({ error: 'ไม่พบข้อมูล Order Journey' });
        const parts = await setBig(r, 'o2o-j', JSON.stringify({ updatedAt, data: b.data }));
        return res.status(200).json({ ok: true, updatedAt, parts });
      }
      if (q.k === 'shift') {
        // ตารางกะ Picker: รายการเวอร์ชัน (o2o-s:idx) + ตารางแต่ละเวอร์ชัน (o2o-s:<id>) เก็บล่าสุด 60 เวอร์ชัน
        let list = [];
        try { list = JSON.parse(await r.get('o2o-s:idx') || '[]'); } catch (e) { list = []; }
        if (b.check === true) return res.status(200).json({ ok: true });
        if (b.del != null) {
          const id = String(b.del);
          if (!SID.test(id)) return res.status(400).json({ error: 'รหัสเวอร์ชันไม่ถูกต้อง' });
          await delBig(r, 'o2o-s:' + id);
          list = list.filter((e) => String(e.id) !== id);
          await r.set('o2o-s:idx', JSON.stringify(list));
          return res.status(200).json({ ok: true, updatedAt, list });
        }
        const p = b.put || {};
        const e = p.entry || {};
        const id = String(e.id || '');
        if (!SID.test(id) || !p.payload || typeof p.payload !== 'object' || !Array.isArray(p.payload.grid)) {
          return res.status(400).json({ error: 'ไม่พบข้อมูลตารางกะ' });
        }
        const en = { id, at: Number(e.at) || Date.now(), sheet: String(e.sheet || '').slice(0, 60), m: Number(e.m) || 0, y: Number(e.y) || 0, kw: String(e.kw || '').slice(0, 60), n: Number(e.n) || 0, man: Number(e.man) || 0, file: String(e.file || '').slice(0, 120) };
        await setBig(r, 'o2o-s:' + id, JSON.stringify(p.payload));
        list = [en].concat(list.filter((x) => String(x.id) !== id));
        for (const old of list.slice(60)) await delBig(r, 'o2o-s:' + old.id);
        list = list.slice(0, 60);
        await r.set('o2o-s:idx', JSON.stringify(list));
        return res.status(200).json({ ok: true, updatedAt, list });
      }
      if (!b.sheets || typeof b.sheets !== 'object') {
        return res.status(400).json({ error: 'ไม่พบข้อมูลชีต' });
      }
      const parts = await setBig(r, KEY, JSON.stringify({ updatedAt, fileName: String(b.fileName || ''), sheets: b.sheets }));
      return res.status(200).json({ ok: true, updatedAt, parts });
    }
    // อ่านข้อมูล: เปิดให้ดูได้โดยไม่ใส่รหัสเฉพาะตารางกะ (Staff), Order Journey และลำดับ Trip
    // ที่เหลือ (ทะเบียนพนักงาน, VIP, รายชื่อลูกค้า, Productivity ฯลฯ) ต้องส่งรหัส Operation มาใน header x-o2o-pw
    if (q.k === 'job') {
      const okPw = process.env.UPLOAD_PASSWORD && req.headers['x-o2o-pw'] === process.env.UPLOAD_PASSWORD;
      const jobs = Object.values(await r.hgetall(JOB)).map((v) => JSON.parse(v));
      if (!okPw) jobs.forEach((j) => { delete j.tel; }); // Staff ไม่เห็นเบอร์โทร
      return res.status(200).json({ jobs });
    }
    const OPEN_READ = new Set(['shift', 'oj', 'tpin']);
    // Code ดูข้อมูลลูกค้า: Opr. ตั้งเองในหน้าอัปโหลด · ใส่ถูก = ได้ token สำหรับอ่านชุดติดตามงานแบบเห็นชื่อ/เบอร์ (อัปโหลด แก้ไข ลบ ไม่ได้)
    const hp = String(req.headers['x-o2o-pw'] || '');
    const isOp = !!hp && hp === process.env.UPLOAD_PASSWORD;
    const vcode = hp && !isOp ? await r.get(VCODE) : null;
    const okOp = isOp || (!!vcode && hp === vtok(vcode));
    if (q.k === 'vcode') {
      if (!isOp) return res.status(401).json({ error: 'ต้องเข้าแบบ Operation' });
      return res.status(200).json({ code: (await r.get(VCODE)) || '' });
    }
    if (q.k === 'vok') return res.status(okOp ? 200 : 401).json({ ok: okOp });
    if (q.k === 'vpw') {
      const rk = 'o2o-vrl:' + String(req.headers['x-forwarded-for'] || '').split(',')[0].trim();
      if (Number(await r.get(rk)) >= 20) return res.status(429).json({ error: 'ลองหลายครั้งเกินไป' });
      const c = await r.get(VCODE);
      let given = '';
      try { given = decodeURIComponent(String(req.headers['x-o2o-code'] || '')).trim(); } catch (e) { given = ''; }
      if (c && given && given.toLowerCase() === c.toLowerCase()) return res.status(200).json({ ok: true, token: vtok(c) });
      if ((await r.incr(rk)) === 1) await r.expire(rk, 600);
      return res.status(401).json({ error: c ? 'code ไม่ถูกต้อง' : 'ยังไม่ได้ตั้ง code ให้ Opr. ตั้งในหน้าอัปโหลดไฟล์ก่อน' });
    }
    if (DT_READ.has(String(q.k || ''))) {
      const send = res.send.bind(res);
      if (!okOp) res.send = (v) => {
        if (typeof v !== 'string' || res.statusCode !== 200) return send(v);
        res.send = send;
        return send(maskDt(String(q.k), v));
      };
    } else if (!OPEN_READ.has(String(q.k || ''))) {
      const pw = req.headers['x-o2o-pw'];
      if (!process.env.UPLOAD_PASSWORD || !pw || pw !== process.env.UPLOAD_PASSWORD) {
        return res.status(401).json({ error: 'ต้องเข้าแบบ Operation (ใส่รหัส) ก่อนดูข้อมูลนี้', locked: true });
      }
    }
    if (q.k === 'oos') {
      const v = await getBig(r, 'o2o-o');
      if (!v) return res.status(404).json({ error: 'ยังไม่มีข้อมูล OOS' });
      res.setHeader('Content-Type', 'application/json');
      return res.status(200).send(v);
    }
    if (q.k === 'drv') {
      const v = await getBig(r, 'o2o-v');
      if (!v) return res.status(404).json({ error: 'ยังไม่มีข้อมูล' });
      res.setHeader('Content-Type', 'application/json');
      return res.status(200).send(v);
    }
    if (q.k === 'prod' || q.k === 'prodrt') {
      const v = await getBig(r, q.k === 'prodrt' ? 'o2o-pr' : 'o2o-p');
      if (!v) return res.status(404).json({ error: 'ยังไม่มีข้อมูล' });
      res.setHeader('Content-Type', 'application/json');
      return res.status(200).send(v);
    }
    if (q.k === 'daily' || q.k === 'ontime') {
      const P = q.k === 'ontime' ? 'o2o-x' : 'o2o-d';
      if (q.d) {
        if (!DATE.test(String(q.d))) return res.status(400).json({ error: 'วันที่ไม่ถูกต้อง' });
        const v = await getBig(r, P + ':' + q.d);
        if (!v) return res.status(404).json({ error: 'ไม่พบข้อมูลวันที่นี้' });
        res.setHeader('Content-Type', 'application/json');
        return res.status(200).send(v);
      }
      const dates = (await r.smembers(P + ':idx')).filter((d) => DATE.test(d)).sort();
      const metas = [];
      for (const d of dates) {
        const m = await r.get(P + ':m:' + d);
        if (m) metas.push(JSON.parse(m));
      }
      return res.status(200).json({ days: metas });
    }
    if (q.k === 'load') {
      const v = await getBig(r, 'o2o-l');
      if (!v) return res.status(404).json({ error: 'ยังไม่มีข้อมูล Loading' });
      res.setHeader('Content-Type', 'application/json');
      return res.status(200).send(v);
    }
    if (q.k === 'vip') {
      const v = await r.get('o2o-vip');
      res.setHeader('Cache-Control', 'no-store');
      return res.status(200).json(v ? JSON.parse(v) : { list: [], updatedAt: null });
    }
    if (q.k === 'ptk') {
      const v = await getBig(r, 'o2o-pt');
      res.setHeader('Cache-Control', 'no-store');
      if (!v) return res.status(200).json({ m: null, updatedAt: null });
      res.setHeader('Content-Type', 'application/json');
      return res.status(200).send(v);
    }
    if (q.k === 'odsz') {
      const v = await getBig(r, 'o2o-z');
      res.setHeader('Cache-Control', 'no-store');
      if (!v) return res.status(200).json({ m: null, updatedAt: null });
      res.setHeader('Content-Type', 'application/json');
      return res.status(200).send(v);
    }
    if (q.k === 'staff') {
      const v = await getBig(r, 'o2o-staff');
      res.setHeader('Cache-Control', 'no-store');
      if (!v) return res.status(200).json({ list: [], updatedAt: null });
      res.setHeader('Content-Type', 'application/json');
      return res.status(200).send(v);
    }
    if (q.k === 'otr') {
      const v = await getBig(r, 'o2o-tr');
      res.setHeader('Cache-Control', 'no-store');
      if (!v) return res.status(200).json({ days: null, updatedAt: null });
      res.setHeader('Content-Type', 'application/json');
      return res.status(200).send(v);
    }
    if (q.k === 'tpin') {
      const v = await r.get('o2o-tp');
      res.setHeader('Cache-Control', 'no-store');
      return res.status(200).json(v ? JSON.parse(v) : { v: '', updatedAt: null });
    }
    if (q.k === 'oj') {
      const v = await getBig(r, 'o2o-j');
      if (!v) return res.status(404).json({ error: 'ยังไม่มีข้อมูล Order Journey' });
      res.setHeader('Content-Type', 'application/json');
      res.setHeader('Cache-Control', 'no-store');
      const okPw = process.env.UPLOAD_PASSWORD && req.headers['x-o2o-pw'] === process.env.UPLOAD_PASSWORD;
      if (okPw) return res.status(200).send(v);
      // ไม่ได้ใส่รหัส: ซ่อนชื่อลูกค้าและหมายเหตุ (อาจมีที่อยู่/เบอร์โทร)
      try {
        const j = JSON.parse(v);
        const O = j && j.data && j.data.o;
        if (O && typeof O === 'object') {
          for (const k of Object.keys(O)) {
            const o = O[k];
            if (!o || typeof o !== 'object') continue;
            if (o.cust) o.cust = 'ลูกค้า (ซ่อนชื่อ)';
            if (o.rem) o.rem = '';
          }
        }
        if (j) j.masked = true;
        return res.status(200).json(j);
      } catch (e) {
        return res.status(500).json({ error: 'อ่านข้อมูล Order Journey ไม่ได้' });
      }
    }
    if (q.k === 'shift') {
      if (q.id) {
        if (!SID.test(String(q.id))) return res.status(400).json({ error: 'รหัสเวอร์ชันไม่ถูกต้อง' });
        const v = await getBig(r, 'o2o-s:' + q.id);
        if (!v) return res.status(404).json({ error: 'ไม่พบตารางกะนี้' });
        res.setHeader('Content-Type', 'application/json');
        return res.status(200).send(v);
      }
      let list = [];
      try { list = JSON.parse(await r.get('o2o-s:idx') || '[]'); } catch (e) { list = []; }
      return res.status(200).json({ list });
    }
    const v = await getBig(r, KEY);
    if (!v) return res.status(404).json({ error: 'ยังไม่มีข้อมูลที่อัปโหลด' });
    res.setHeader('Content-Type', 'application/json');
    return res.status(200).send(v);
  } catch (e) {
    return res.status(500).json({ error: 'เซิร์ฟเวอร์ผิดพลาด: ' + e.message });
  } finally {
    r.disconnect();
  }
};
