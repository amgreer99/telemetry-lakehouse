// Open MCT plugin for the example lakehouse: the channel dictionary as objects, history from cacheable Arrow M4 tiles
// (tile service behind Apache's cache, D10), realtime from the live edge over Server-Sent Events (D9), and
// limits from the dictionary.
// Needs Open MCT 4.x and apache-arrow's UMD build (global `Arrow`).
(function () {
  const LEVELS = [['100ms', 100], ['1s', 1e3], ['10s', 1e4], ['1m', 6e4], ['10m', 6e5], ['1h', 3.6e6]];
  const TILE_BUCKETS = 1000;
  const RAW_TILE_MS = 600000;
  const RING_MS = 2 * 3600 * 1000;

  function LakePlugin(opts) {
    const o = Object.assign({ api: '/api/v1', live: '/live/v1' }, opts || {});

    async function getJSON(url, signal) {
      const r = await fetch(url, { signal, credentials: 'same-origin' });
      if (!r.ok) throw new Error(`${r.status} ${url}`);
      return r.json();
    }
    async function getArrow(url, signal) {
      const r = await fetch(url, { signal, credentials: 'same-origin' });
      if (!r.ok) throw new Error(`${r.status} ${url}`);
      return Arrow.tableFromIPC(new Uint8Array(await r.arrayBuffer()));
    }
    const num = (x) => (x === null || x === undefined ? null : Number(x));

    // ------------------------------------------------------------------ dictionary -> objects
    let dictPromise = null;
    function dictionary() {
      if (!dictPromise) {
        dictPromise = getJSON(`${o.api}/dictionary`).then((rows) => {
          const byName = new Map(rows.map((r) => [r.name, r]));
          const subs = [...new Set(rows.map((r) => r.subsystem))];
          return { rows, byName, subs };
        });
      }
      return dictPromise;
    }
    const id = (key) => ({ namespace: 'lake', key });

    function channelObject(r) {
      const value = { key: 'value', name: r.name, units: r.units || undefined, hints: { range: 1 } };
      if (r.type === 'STATUS' && r.labels) {
        value.format = 'enum';
        value.enumerations = r.labels.map((s, i) => ({ value: i, string: s }));
      } else {
        value.format = 'float';
      }
      return {
        identifier: id(`ch:${r.name}`), name: r.name, type: 'lake.channel', location: `lake:sub:${r.subsystem}`,
        notes: r.description, telemetry: {
          values: [value, { key: 'utc', source: 'utc', name: 'Timestamp', format: 'utc', hints: { domain: 1 } }]
        }
      };
    }

    const DISPLAYS = [
      { key: 'disp:power', name: 'Power overview (overlay plot)', type: 'telemetry.plot.overlay',
        channels: ['PWR_BUS_V', 'BATT_V'] },
      { key: 'disp:currents', name: 'Currents (overlay plot)', type: 'telemetry.plot.overlay',
        channels: ['PWR_BUS_I', 'PWR_SA_I'] },
      { key: 'disp:thermal', name: 'Thermal panels (stacked plot)', type: 'telemetry.plot.stacked',
        channels: ['THRM_PANEL_PX', 'THRM_PANEL_MX', 'BATT_TEMP'] },
      { key: 'disp:status', name: 'Spacecraft status (LAD table)', type: 'LadTable',
        channels: ['PWR_MODE', 'ADCS_MODE', 'FSW_MODE', 'INST_STATE', 'COMM_RX_LOCK', 'PWR_BUS_V', 'BATT_SOC', 'BATT_TEMP', 'CDH_CPU_LOAD'] },
    ];

    const edited = new Map();     // display tweaks (plot series colours etc.) kept for this page session
    const objectProvider = {
      create: async (obj) => { edited.set(obj.identifier.key, obj); return true; },
      update: async (obj) => { edited.set(obj.identifier.key, obj); return true; },
      async get(identifier) {
        const k = identifier.key;
        if (edited.has(k)) return edited.get(k);
        const d = await dictionary();
        if (k === 'root') {
          return { identifier, name: 'Spacecraft', type: 'folder', location: 'ROOT',
                   composition: [id('displays'), ...d.subs.map((s) => id(`sub:${s}`))] };
        }
        if (k === 'displays') {
          return { identifier, name: 'Displays', type: 'folder', location: 'lake:root',
                   composition: DISPLAYS.map((x) => id(x.key)) };
        }
        if (k.startsWith('sub:')) {
          const s = k.slice(4);
          return { identifier, name: s, type: 'folder', location: 'lake:root',
                   composition: d.rows.filter((r) => r.subsystem === s).map((r) => id(`ch:${r.name}`)) };
        }
        if (k.startsWith('ch:')) return channelObject(d.byName.get(k.slice(3)));
        const disp = DISPLAYS.find((x) => x.key === k);
        if (disp) {
          const obj = { identifier, name: disp.name, type: disp.type, location: 'lake:displays',
                        composition: disp.channels.map((n) => id(`ch:${n}`)) };
          if (disp.type === 'telemetry.plot.overlay') obj.configuration = { series: [] };
          if (disp.type === 'telemetry.plot.stacked') obj.configuration = { series: [] };
          return obj;
        }
        throw new Error(`unknown object ${k}`);
      }
    };

    // ------------------------------------------------------------------ history from tiles
    function chooseLevel(start, end, size) {
      const want = (end - start) / Math.max(size || 1000, 1);
      let pick = LEVELS[0];
      for (const l of LEVELS) if (l[1] <= want) pick = l;
      return pick;
    }
    function tileRange(start, end, span) {
      const out = [];
      for (let i = Math.floor(start / span); i * span < end; i++) out.push(i);
      return out;
    }
    async function requestMinmax(name, start, end, size, signal) {
      const [level, bw] = chooseLevel(start, end, size);
      const tiles = tileRange(start, end, bw * TILE_BUCKETS);
      const tables = await Promise.all(tiles.map((i) =>
        getArrow(`${o.api}/tile/${encodeURIComponent(name)}/${level}/${i}.arrow`, signal)));
      const pts = [];
      for (const t of tables) {
        if (!t.numRows) continue;
        const col = (k) => t.getChild(k);
        const cols = ['t_first', 'v_first', 't_min', 'v_min', 't_max', 'v_max', 't_last', 'v_last'].map(col);
        for (let i = 0; i < t.numRows; i++) {
          const four = [[cols[0].get(i), cols[1].get(i)], [cols[2].get(i), cols[3].get(i)],
                        [cols[4].get(i), cols[5].get(i)], [cols[6].get(i), cols[7].get(i)]]
            .map(([ts, v]) => [num(ts), num(v)]).sort((a, b) => a[0] - b[0]);
          let last = null;
          for (const [ts, v] of four) {
            if (ts === last || ts < start || ts >= end || v === null || Number.isNaN(v)) continue;
            pts.push({ id: name, utc: ts, value: v }); last = ts;
          }
        }
      }
      return pts;
    }
    async function requestRaw(name, start, end, signal) {
      const tiles = tileRange(start, end, RAW_TILE_MS);
      if (tiles.length > 144) {          // more than a day of raw points: fall back to buckets
        return requestMinmax(name, start, end, 2000, signal);
      }
      const tables = await Promise.all(tiles.map((i) =>
        getArrow(`${o.api}/tile/${encodeURIComponent(name)}/raw/${i}.arrow`, signal)));
      const pts = [];
      for (const t of tables) {
        const ts = t.getChild('t'), v = t.getChild('v');
        for (let i = 0; i < t.numRows; i++) {
          const tn = num(ts.get(i));
          if (tn >= start && tn < end) pts.push({ id: name, utc: tn, value: num(v.get(i)) });
        }
      }
      return pts;
    }
    async function fillSeam(name, pts, start, end, signal) {
      // the lake is up to a minute behind; the live edge's ring covers the last 2 h
      if (end < Date.now() - RING_MS) return pts;
      const since = pts.length ? pts[pts.length - 1].utc : start;
      try {
        const recent = await getJSON(`${o.live}/recent?ch=${encodeURIComponent(name)}&since=${since}`, signal);
        for (const [t, v] of recent) if (t >= start && t < end) pts.push({ id: name, utc: t, value: v });
      } catch (e) { console.warn('live seam fill failed', e); }
      return pts;
    }
    async function requestLatest(name, signal) {
      try {
        const recent = await getJSON(`${o.live}/recent?ch=${encodeURIComponent(name)}&since=${Date.now() - 60000}`, signal);
        if (recent.length) { const [t, v] = recent[recent.length - 1]; return [{ id: name, utc: t, value: v }]; }
      } catch (e) { /* fall back to the lake */ }
      const t = await getArrow(`${o.api}/latest?ch=${encodeURIComponent(name)}`, signal);
      if (!t.numRows) return [];
      return [{ id: name, utc: num(t.getChild('t').get(0)), value: num(t.getChild('v').get(0)) }];
    }

    // ------------------------------------------------------------------ realtime: one shared EventSource per page
    const subs = new Map();      // name -> Set(callback)
    let es = null;
    function ensureStream() {
      if (es) return;
      es = new EventSource(`${o.live}/stream`);
      es.addEventListener('points', (ev) => {
        const batch = JSON.parse(ev.data);
        for (const [name, pts] of Object.entries(batch)) {
          const cbs = subs.get(name);
          if (!cbs) continue;
          for (const [t, v] of pts) for (const cb of cbs) cb({ id: name, utc: t, value: v });
        }
      });
      es.addEventListener('alert', (ev) => {
        const a = JSON.parse(ev.data);
        if (window.openmct) window.openmct.notifications.alert(`Provisional live alert: ${a.rule} (from ${new Date(a.t_start).toISOString()})`);
      });
    }

    const telemetryProvider = {
      supportsRequest: (d) => d.type === 'lake.channel',
      supportsSubscribe: (d) => d.type === 'lake.channel',
      async request(d, opts = {}) {
        const name = d.identifier.key.slice(3);
        const { start, end, size, strategy, signal } = opts;
        if (strategy === 'latest' || size === 1) return requestLatest(name, signal);
        const pts = strategy === 'minmax' ? await requestMinmax(name, start, end, size, signal)
                                          : await requestRaw(name, start, end, signal);
        return fillSeam(name, pts, start, end, signal);
      },
      subscribe(d, callback) {
        const name = d.identifier.key.slice(3);
        if (!subs.has(name)) subs.set(name, new Set());
        subs.get(name).add(callback);
        ensureStream();
        return () => { const s = subs.get(name); s.delete(callback); if (!s.size) subs.delete(name); };
      }
    };

    // ------------------------------------------------------------------ limits from the dictionary
    const limitProvider = {
      supportsLimits: (d) => d.type === 'lake.channel',
      getLimitEvaluator(d) {
        const name = d.identifier.key.slice(3);
        let r = null;
        dictionary().then((x) => { r = x.byName.get(name); });
        return {
          evaluate(datum) {
            if (!r || datum.value === undefined) return undefined;
            const v = datum.value;
            if (r.crit_hi !== null && v >= r.crit_hi) return { cssClass: 'is-limit--red is-limit--upr', name: 'Red High' };
            if (r.crit_lo !== null && v <= r.crit_lo) return { cssClass: 'is-limit--red is-limit--lwr', name: 'Red Low' };
            if (r.warn_hi !== null && v >= r.warn_hi) return { cssClass: 'is-limit--yellow is-limit--upr', name: 'Yellow High' };
            if (r.warn_lo !== null && v <= r.warn_lo) return { cssClass: 'is-limit--yellow is-limit--lwr', name: 'Yellow Low' };
            return undefined;
          }
        };
      },
      getLimits(d) {
        const lim = dictionary().then((x) => {
        const r = x.byName.get(d.identifier.key.slice(3));
        const out = {};
        const band = (lo, hi, color) => {
          // Open MCT's limit views need both sides; one-sided limits are still coloured by the evaluator
          if (lo === null || hi === null) return null;
          return { low: { color, value: lo }, high: { color, value: hi } };
        };
        const w = band(r.warn_lo, r.warn_hi, 'yellow'); if (w) out.WARNING = w;
        const c = band(r.crit_lo, r.crit_hi, 'red'); if (c) out.CRITICAL = c;
        return out;
        });
        return { limits: () => lim };
      }
    };

    return function install(openmct) {
      window.openmct = openmct;
      openmct.types.addType('lake.channel', { name: 'Telemetry channel', description: 'A channel from the lake dictionary',
                                             cssClass: 'icon-telemetry', creatable: false });
      openmct.objects.addRoot(id('root'));
      openmct.objects.addProvider('lake', objectProvider);
      openmct.telemetry.addProvider(telemetryProvider);
      openmct.telemetry.addProvider(limitProvider);
    };
  }
  window.LakePlugin = LakePlugin;
})();
