// Descarga los GTFS (Tranvías da Coruña + Xunta) y los compacta en data/gtfs.json,
// recortando el interurbano a los concellos del área.
//
//   node scripts/update-gtfs.mjs            descarga y procesa
//   node scripts/update-gtfs.mjs --offline  procesa lo que haya en data/raw
//
// Fuente: espejo de Mobility Database del NAP (Ministerio de Transportes), que no exige API key.
// Requiere el comando `unzip` en el sistema.
import { spawn } from 'node:child_process';
import { createInterface } from 'node:readline';
import { createWriteStream, existsSync, mkdirSync, renameSync, writeFileSync, statSync } from 'node:fs';
import { pipeline } from 'node:stream/promises';
import { Readable } from 'node:stream';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { parseCsvLine } from '../core/csv.mjs';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const RAW = join(root, 'data', 'raw');
const OUT = join(root, 'data', 'gtfs.json');

export const FEEDS = {
  u: { name: 'Tranvías da Coruña (urbano)', file: 'urbano.zip', url: 'https://files.mobilitydatabase.org/mdb-2767/latest.zip' },
  x: { name: 'Xunta de Galicia (interurbano)', file: 'xunta.zip', url: 'https://files.mobilitydatabase.org/mdb-2821/latest.zip' },
};

// Concellos (código INE) del interurbano que se conservan. El zone_id de la Xunta empieza por ellos.
// A Coruña, Culleredo (O Burgo), Oleiros, Cambre, Arteixo, Abegondo, Bergondo, Sada.
const MUNICIPIOS = new Set(['15030', '15031', '15058', '15017', '15005', '15001', '15008', '15075']);

async function download(feed) {
  const dst = join(RAW, feed.file);
  const tmp = dst + '.part';
  process.stdout.write(`descargando ${feed.name}… `);
  const res = await fetch(feed.url, { redirect: 'follow' });
  if (!res.ok) throw new Error(`${feed.url}: HTTP ${res.status}`);
  await pipeline(Readable.fromWeb(res.body), createWriteStream(tmp));
  renameSync(tmp, dst);
  console.log(`${(statSync(dst).size / 1e6).toFixed(1)} MB`);
}

/** Recorre un CSV dentro del zip línea a línea, llamando a onRow(obj). */
function readCsv(zip, name, onRow) {
  return new Promise((resolve, reject) => {
    const p = spawn('unzip', ['-p', zip, name]);
    const rl = createInterface({ input: p.stdout, crlfDelay: Infinity });
    let header = null;
    let err = '';
    p.stderr.on('data', (d) => (err += d));
    rl.on('line', (line) => {
      if (!line) return;
      if (!header) {
        header = parseCsvLine(line.replace(/^﻿/, ''));
        return;
      }
      const v = parseCsvLine(line);
      const o = {};
      for (let i = 0; i < header.length; i++) o[header[i]] = v[i] ?? '';
      onRow(o);
    });
    p.on('close', (code) => {
      if (code === 11) return resolve(false); // fichero no existe en el zip
      if (code !== 0 && !header) return reject(new Error(`unzip ${name}: ${err || code}`));
      resolve(true);
    });
  });
}

const toSec = (t) => {
  if (!t) return null;
  const [h, m, s] = t.split(':').map(Number);
  return h * 3600 + m * 60 + (s || 0);
};

const ymd = (d) => d.toISOString().slice(0, 10).replaceAll('-', '');
const parseYmd = (s) => new Date(Date.UTC(+s.slice(0, 4), +s.slice(4, 6) - 1, +s.slice(6, 8)));

async function processFeed(prefix, out) {
  const zip = join(RAW, FEEDS[prefix].file);
  const stopIndex = new Map(); // gtfs stop_id -> índice global
  const isX = prefix === 'x';

  await readCsv(zip, 'stops.txt', (r) => {
    if (r.location_type && r.location_type !== '0') return;
    if (isX && !MUNICIPIOS.has((r.zone_id || '').split('-')[0])) return;
    const lat = +r.stop_lat, lon = +r.stop_lon;
    if (!lat || !lon) return;
    // rt: referencia para la API de tiempo real.
    //  urbano: id de parada de iTranvías (= stop_id del GTFS)
    //  Xunta: id SITME para SIRI (= stop_code sin el dígito de andén)
    const rt = isX ? String(+r.stop_code % 1e6) : r.stop_id;
    const name = isX ? r.stop_name : (r.stop_desc || r.stop_name);
    stopIndex.set(r.stop_id, out.stops.length);
    out.stops.push([`${prefix}:${r.stop_id}`, name.trim(), +lat.toFixed(6), +lon.toFixed(6), isX ? 1 : 0, rt, isX ? (r.zone_id || '').split('-')[0] : '15030']);
  });

  const routeIndex = new Map();
  await readCsv(zip, 'routes.txt', (r) => {
    routeIndex.set(r.route_id, out.routes.length);
    let short = r.route_short_name, color = r.route_color || '';
    if (isX) {
      // XG881042 -> contrato XG881, línea 042
      const m = /^(XG\d{3})(\d{3})$/.exec(short);
      short = m ? m[2] : short;
      color = color || '1f6fb2';
    }
    out.routes.push([`${prefix}:${r.route_id}`, short, r.route_long_name, color || '666666', isX ? 1 : 0, isX ? r.route_short_name : r.route_id]);
  });
  // Colores reales de las líneas urbanas (los da iTranvías, no el GTFS).
  if (!isX) await enrichUrbanColors(out, routeIndex);

  // Servicios: fechas activas por service_id.
  const cal = new Map();
  await readCsv(zip, 'calendar.txt', (r) => cal.set(r.service_id, { r, add: [], rem: [] }));
  await readCsv(zip, 'calendar_dates.txt', (r) => {
    let s = cal.get(r.service_id);
    if (!s) cal.set(r.service_id, (s = { r: null, add: [], rem: [] }));
    (r.exception_type === '1' ? s.add : s.rem).push(r.date);
  });

  const tripMeta = new Map(); // trip_id -> {route, service, headsign}
  await readCsv(zip, 'trips.txt', (r) => {
    if (!routeIndex.has(r.route_id)) return;
    tripMeta.set(r.trip_id, { route: routeIndex.get(r.route_id), service: r.service_id, headsign: r.trip_headsign || '' });
  });

  const usedServices = new Map(); // service_id -> índice global
  let cur = null;
  const flush = () => {
    if (!cur || cur.stops.length < 2) return;
    const m = tripMeta.get(cur.id);
    if (!m) return;
    let si = usedServices.get(m.service);
    if (si === undefined) {
      si = out.services.length;
      usedServices.set(m.service, si);
      out.services.push(`${prefix}:${m.service}`);
    }
    // [ruta, servicio, destino, paradas[], tiempos[arr,dep,...], flags[] | 0]
    const flags = cur.flags.some((f) => f) ? cur.flags : 0;
    out.trips.push([m.route, si, m.headsign, cur.stops, cur.times, flags]);
  };
  await readCsv(zip, 'stop_times.txt', (r) => {
    if (cur && cur.id !== r.trip_id) {
      cur.rows.sort((a, b) => a.seq - b.seq);
      finalize(cur);
      flush();
      cur = null;
    }
    if (!cur) cur = { id: r.trip_id, rows: [], stops: [], times: [], flags: [] };
    cur.rows.push({ seq: +r.stop_sequence, stop: r.stop_id, a: toSec(r.arrival_time), d: toSec(r.departure_time), pu: +(r.pickup_type || 0), dr: +(r.drop_off_type || 0) });
  });
  if (cur) {
    cur.rows.sort((a, b) => a.seq - b.seq);
    finalize(cur);
    flush();
  }

  function finalize(t) {
    for (const row of t.rows) {
      const si = stopIndex.get(row.stop);
      if (si === undefined) continue; // fuera del área
      let a = row.a ?? row.d, d = row.d ?? row.a;
      if (a == null) continue;
      t.stops.push(si);
      t.times.push(a, d);
      // bit 1: no se puede subir, bit 2: no se puede bajar
      t.flags.push((row.pu === 1 ? 1 : 0) | (row.dr === 1 ? 2 : 0));
    }
  }

  // Calendario: lista de días activos por servicio usado (ventana de 120 días desde hoy-1).
  const start = new Date();
  start.setUTCDate(start.getUTCDate() - 1);
  const days = [];
  for (let i = 0; i < 120; i++) {
    const d = new Date(start);
    d.setUTCDate(d.getUTCDate() + i);
    days.push(d);
  }
  for (const [sid, gi] of usedServices) {
    const s = cal.get(sid);
    if (!s) continue;
    const add = new Set(s.add), rem = new Set(s.rem);
    for (const d of days) {
      const key = ymd(d);
      let on = add.has(key);
      if (!on && s.r && !rem.has(key)) {
        const wd = ['sunday', 'monday', 'tuesday', 'wednesday', 'thursday', 'friday', 'saturday'][d.getUTCDay()];
        on = s.r[wd] === '1' && key >= s.r.start_date && key <= s.r.end_date;
      }
      if (on) (out.calendar[key] ??= []).push(gi);
    }
  }
  console.log(`  ${prefix}: ${stopIndex.size} paradas, ${routeIndex.size} líneas, ${usedServices.size} servicios`);
}

async function enrichUrbanColors(out, routeIndex) {
  try {
    const res = await fetch('https://itranvias.com/queryitr_v3.php?func=7&dato=20160101T000000_gl_0_20160101T000000', { signal: AbortSignal.timeout(15000) });
    const j = await res.json();
    for (const l of j.iTranvias?.actualizacion?.lineas ?? []) {
      const i = routeIndex.get(String(l.id));
      if (i !== undefined && l.color) out.routes[i][3] = l.color;
    }
  } catch (e) {
    console.warn('  no pude leer colores de iTranvías:', e.message);
  }
}

export async function updateGtfs({ offline = false } = {}) {
  mkdirSync(RAW, { recursive: true });
  for (const [k, f] of Object.entries(FEEDS)) {
    if (!offline) await download(f);
    else if (!existsSync(join(RAW, f.file))) throw new Error(`falta data/raw/${f.file}`);
  }
  const out = { generated: new Date().toISOString(), stops: [], routes: [], services: [], trips: [], calendar: {} };
  for (const k of Object.keys(FEEDS)) await processFeed(k, out);
  // Rango de fechas con servicio, para avisar cuando los datos caduquen.
  const keys = Object.keys(out.calendar).sort();
  out.validFrom = keys[0];
  out.validTo = keys.at(-1);
  writeFileSync(OUT + '.tmp', JSON.stringify(out));
  renameSync(OUT + '.tmp', OUT);
  console.log(`gtfs.json: ${out.trips.length} viajes, válido ${out.validFrom}–${out.validTo}, ${(statSync(OUT).size / 1e6).toFixed(1)} MB`);
  return out;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  updateGtfs({ offline: process.argv.includes('--offline') }).catch((e) => {
    console.error(e);
    process.exit(1);
  });
}

export { parseYmd };
