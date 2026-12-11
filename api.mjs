// Contas da Casa - API (Netlify Function v2, sem dependências externas)
// Guarda os dados no Turso pela API HTTP e controla o login por cookie assinado.
//
// Variáveis de ambiente (configure no painel do Netlify):
//   TURSO_DATABASE_URL  endereço do banco (libsql://nome-org.turso.io)
//   TURSO_AUTH_TOKEN    token do banco
//   APP_SECRET          texto longo e aleatório (32+ caracteres) usado para assinar o login
//   APP_USERS           JSON: [{"email":"a@x.com","senha":"..."},{"email":"b@x.com","senha":"..."}]
import crypto from 'node:crypto';

const env = k => (process.env[k] || '').trim();
const dbUrl = () => env('TURSO_DATABASE_URL').replace(/^libsql:\/\//, 'https://').replace(/^turso:\/\//, 'https://').replace(/\/+$/, '');

function users() {
  try { const u = JSON.parse(env('APP_USERS') || '[]'); return Array.isArray(u) ? u.filter(x => x && x.email && x.senha) : []; }
  catch { return []; }
}
function configProblem() {
  const miss = [];
  if (!env('TURSO_DATABASE_URL')) miss.push('TURSO_DATABASE_URL');
  if (!env('TURSO_AUTH_TOKEN')) miss.push('TURSO_AUTH_TOKEN');
  if (env('APP_SECRET').length < 16) miss.push('APP_SECRET (mínimo 16 caracteres)');
  if (!users().length) miss.push('APP_USERS (JSON válido com e-mail e senha)');
  return miss.length ? 'Faltam variáveis no Netlify: ' + miss.join(', ') + '. Depois de configurar, faça um novo deploy.' : '';
}

/* ---------------- Turso (Hrana sobre HTTP) ---------------- */
const enc = v => {
  if (v == null) return { type: 'null' };
  if (typeof v === 'boolean') return { type: 'integer', value: v ? '1' : '0' };
  if (typeof v === 'number') return Number.isInteger(v) ? { type: 'integer', value: String(v) } : { type: 'float', value: v };
  return { type: 'text', value: String(v) };
};
const dec = v => {
  if (!v || v.type === 'null') return null;
  if (v.type === 'integer' || v.type === 'float') return Number(v.value);
  return v.value;
};
async function pipeline(stmts) {
  const body = { requests: [...stmts.map(s => ({ type: 'execute', stmt: { sql: s[0], args: (s[1] || []).map(enc) } })), { type: 'close' }] };
  const r = await fetch(dbUrl() + '/v2/pipeline', {
    method: 'POST',
    headers: { Authorization: 'Bearer ' + env('TURSO_AUTH_TOKEN'), 'Content-Type': 'application/json' },
    body: JSON.stringify(body)
  });
  if (!r.ok) throw new Error('Turso respondeu ' + r.status + ': ' + (await r.text()).slice(0, 200));
  const j = await r.json();
  return stmts.map((_, i) => {
    const x = j.results && j.results[i];
    if (!x || x.type !== 'ok') throw new Error('Turso: ' + ((x && x.error && x.error.message) || 'erro desconhecido'));
    const res = x.response.result, cols = res.cols.map(c => c.name);
    return res.rows.map(row => Object.fromEntries(row.map((v, k) => [cols[k], dec(v)])));
  });
}

const INIT = [
  ['CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v INTEGER NOT NULL)'],
  ["INSERT OR IGNORE INTO meta (k, v) VALUES ('rev', 0)"],
  ['CREATE TABLE IF NOT EXISTS config (k TEXT PRIMARY KEY, v TEXT)'],
  ['CREATE TABLE IF NOT EXISTS categories (id TEXT PRIMARY KEY, name TEXT NOT NULL, type TEXT NOT NULL, limit_amt REAL NOT NULL DEFAULT 0)'],
  ["CREATE TABLE IF NOT EXISTS expenses (id TEXT PRIMARY KEY, date TEXT NOT NULL, amount REAL NOT NULL, cat TEXT, descr TEXT NOT NULL DEFAULT '', scope TEXT NOT NULL DEFAULT 'casa', person TEXT NOT NULL DEFAULT '', rec INTEGER NOT NULL DEFAULT 0, ts INTEGER NOT NULL DEFAULT 0)"],
  ["CREATE TABLE IF NOT EXISTS income (id TEXT PRIMARY KEY, date TEXT NOT NULL, amount REAL NOT NULL, descr TEXT NOT NULL DEFAULT '', ts INTEGER NOT NULL DEFAULT 0)"],
  ['CREATE INDEX IF NOT EXISTS idx_exp_date ON expenses(date)'],
  ['CREATE INDEX IF NOT EXISTS idx_inc_date ON income(date)']
];
// Cada alteração sobe o contador "rev"; o app consulta só esse número para saber se algo mudou.
for (const t of ['categories', 'expenses', 'income', 'config'])
  for (const op of ['INSERT', 'UPDATE', 'DELETE'])
    INIT.push([`CREATE TRIGGER IF NOT EXISTS rev_${t}_${op.toLowerCase()} AFTER ${op} ON ${t} BEGIN UPDATE meta SET v = v + 1 WHERE k = 'rev'; END`]);

let ready = null;
function init() {
  if (!ready) ready = pipeline(INIT).catch(e => { ready = null; throw e; });
  return ready;
}

async function currentRev() {
  const [r] = await pipeline([["SELECT v FROM meta WHERE k = 'rev'"]]);
  return r[0] ? r[0].v : 0;
}
async function load() {
  const d = new Date(); d.setUTCMonth(d.getUTCMonth() - 36);
  const since = d.toISOString().slice(0, 7) + '-01';
  const [rev, cats, exp, inc, cfg] = await pipeline([
    ["SELECT v FROM meta WHERE k = 'rev'"],
    ['SELECT id, name, type, limit_amt FROM categories'],
    ['SELECT id, date, amount, cat, descr, scope, person, rec, ts FROM expenses WHERE date >= ? ORDER BY date DESC, ts DESC', [since]],
    ['SELECT id, date, amount, descr, ts FROM income WHERE date >= ? ORDER BY date DESC, ts DESC', [since]],
    ["SELECT v FROM config WHERE k = 'base'"]
  ]);
  return {
    rev: rev[0] ? rev[0].v : 0,
    cats: cats.map(c => ({ id: c.id, name: c.name, type: c.type, limit: c.limit_amt })),
    exp: exp.map(x => ({ id: x.id, date: x.date, amount: x.amount, cat: x.cat, desc: x.descr, scope: x.scope, person: x.person, rec: !!x.rec, ts: x.ts })),
    inc: inc.map(x => ({ id: x.id, date: x.date, amount: x.amount, desc: x.descr, ts: x.ts })),
    base: cfg[0] ? Number(cfg[0].v) || 0 : 0
  };
}

/* ---------------- Validação ---------------- */
class Bad extends Error {}
const bad = m => { throw new Bad(m); };
const str = (v, max) => String(v == null ? '' : v).trim().slice(0, max);
const money = v => { const n = Number(v); return Number.isFinite(n) ? Math.round(n * 100) / 100 : NaN; };
const DATE = /^\d{4}-\d{2}-\d{2}$/;
const ID = /^[A-Za-z0-9_-]{1,64}$/;
const TYPES = ['fixa', 'variavel', 'reserva'];

function catOf(p, requireId) {
  const name = str(p.name, 60); if (!name) bad('Informe o nome da categoria.');
  if (!TYPES.includes(p.type)) bad('Tipo de categoria inválido.');
  const lim = p.limit === '' || p.limit == null ? 0 : money(p.limit);
  if (!(lim >= 0 && lim < 1e9)) bad('Limite inválido.');
  let id = p.id;
  if (id != null && !ID.test(String(id))) bad('Categoria inválida.');
  if (!id) { if (requireId) bad('Categoria inválida.'); id = crypto.randomUUID(); }
  return { id: String(id), name, type: p.type, lim };
}
const UPSERT_CAT = 'INSERT INTO categories (id, name, type, limit_amt) VALUES (?, ?, ?, ?) ON CONFLICT(id) DO UPDATE SET name = excluded.name, type = excluded.type, limit_amt = excluded.limit_amt';

const ACTIONS = {
  async 'cat.save'(p) { const c = catOf(p); await pipeline([[UPSERT_CAT, [c.id, c.name, c.type, c.lim]]]); },
  async 'cat.del'(p) { if (!ID.test(String(p.id))) bad('Categoria inválida.'); await pipeline([['DELETE FROM categories WHERE id = ?', [String(p.id)]]]); },
  async 'cat.seed'(p) {
    if (!Array.isArray(p.list) || !p.list.length || p.list.length > 30) bad('Lista inválida.');
    const st = p.list.map(x => { const c = catOf(x, true); return ['INSERT OR IGNORE INTO categories (id, name, type, limit_amt) VALUES (?, ?, ?, ?)', [c.id, c.name, c.type, c.lim]]; });
    await pipeline(st);
  },
  async 'exp.add'(p) {
    const date = str(p.date, 10); if (!DATE.test(date)) bad('Data inválida.');
    const amount = money(p.amount); if (!(amount > 0 && amount < 1e8)) bad('Valor inválido.');
    const scope = p.scope === 'pessoa' ? 'pessoa' : 'casa';
    const person = scope === 'pessoa' ? str(p.person, 40) : '';
    if (scope === 'pessoa' && !person) bad('Informe o nome de quem gastou.');
    await pipeline([['INSERT INTO expenses (id, date, amount, cat, descr, scope, person, rec, ts) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)',
      [crypto.randomUUID(), date, amount, str(p.cat, 64) || null, str(p.desc, 80), scope, person, p.rec ? 1 : 0, Date.now()]]]);
  },
  async 'exp.del'(p) { if (!ID.test(String(p.id))) bad('Gasto inválido.'); await pipeline([['DELETE FROM expenses WHERE id = ?', [String(p.id)]]]); },
  async 'inc.add'(p) {
    const date = str(p.date, 10); if (!DATE.test(date)) bad('Data inválida.');
    const amount = money(p.amount); if (!(amount > 0 && amount < 1e9)) bad('Valor inválido.');
    await pipeline([['INSERT INTO income (id, date, amount, descr, ts) VALUES (?, ?, ?, ?, ?)', [crypto.randomUUID(), date, amount, str(p.desc, 80), Date.now()]]]);
  },
  async 'inc.del'(p) { if (!ID.test(String(p.id))) bad('Entrada inválida.'); await pipeline([['DELETE FROM income WHERE id = ?', [String(p.id)]]]); },
  async 'base.set'(p) {
    const b = money(p.base); if (!(b >= 0 && b < 1e9)) bad('Valor inválido.');
    await pipeline([["INSERT INTO config (k, v) VALUES ('base', ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v", [String(b)]]]);
  }
};

/* ---------------- Sessão ---------------- */
const sha = s => crypto.createHash('sha256').update(String(s)).digest();
const sign = payload => {
  const b = Buffer.from(JSON.stringify(payload)).toString('base64url');
  return b + '.' + crypto.createHmac('sha256', env('APP_SECRET')).update(b).digest('base64url');
};
function verify(token) {
  if (!token || env('APP_SECRET').length < 16) return null;
  const [b, s] = token.split('.'); if (!b || !s) return null;
  const want = crypto.createHmac('sha256', env('APP_SECRET')).update(b).digest();
  let got; try { got = Buffer.from(s, 'base64url'); } catch { return null; }
  if (got.length !== want.length || !crypto.timingSafeEqual(got, want)) return null;
  try { const p = JSON.parse(Buffer.from(b, 'base64url').toString()); return p.exp > Date.now() ? p : null; } catch { return null; }
}
function cookieOf(req) {
  const o = {};
  for (const part of (req.headers.get('cookie') || '').split(';')) { const i = part.indexOf('='); if (i > 0) o[part.slice(0, i).trim()] = part.slice(i + 1).trim(); }
  return o;
}

const json = (obj, status = 200, extra = {}) => new Response(JSON.stringify(obj), { status, headers: { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store', ...extra } });
const sleep = ms => new Promise(r => setTimeout(r, ms));

export default async (req) => {
  if (req.method !== 'POST') return json({ error: 'Método não permitido.' }, 405);
  const url = new URL(req.url);
  const origin = req.headers.get('origin');
  if (origin) { try { if (new URL(origin).host !== url.host) return json({ error: 'Origem não permitida.' }, 403); } catch { return json({ error: 'Origem inválida.' }, 403); } }
  const raw = await req.text();
  if (raw.length > 30000) return json({ error: 'Pedido grande demais.' }, 413);
  let p; try { p = JSON.parse(raw); } catch { return json({ error: 'Pedido inválido.' }, 400); }
  const action = String(p && p.action || '');
  const secure = url.protocol === 'https:' ? '; Secure' : '';
  const cookieFlags = '; Path=/; HttpOnly; SameSite=Strict' + secure;

  const problem = configProblem();
  const session = problem ? null : verify(cookieOf(req).sess);

  if (action === 'me') return json({ user: session ? { email: session.email } : null, problem: problem || undefined });
  if (problem) return json({ error: problem }, 500);

  if (action === 'login') {
    const email = str(p.email, 120).toLowerCase(), pass = String(p.password || '');
    const u = users().find(x => String(x.email).trim().toLowerCase() === email);
    const ok = crypto.timingSafeEqual(sha(u ? u.senha : crypto.randomUUID()), sha(pass)) && !!u;
    if (!ok) { await sleep(700); return json({ error: 'E-mail ou senha incorretos.' }, 401); }
    const token = sign({ email: String(u.email).trim(), exp: Date.now() + 90 * 24 * 3600 * 1000 });
    return json({ user: { email: String(u.email).trim() } }, 200, { 'Set-Cookie': `sess=${token}${cookieFlags}; Max-Age=${90 * 24 * 3600}` });
  }
  if (action === 'logout') return json({ ok: true }, 200, { 'Set-Cookie': `sess=; Max-Age=0${cookieFlags}` });
  if (!session) return json({ error: 'Sessão expirada. Entre de novo.' }, 401);

  try {
    await init();
    if (action === 'sync') {
      const since = p.since == null ? null : Number(p.since);
      if (since != null && since === await currentRev()) return json({ changed: false });
      return json({ changed: true, ...(await load()) });
    }
    const fn = ACTIONS[action];
    if (!fn) return json({ error: 'Ação desconhecida.' }, 400);
    await fn(p);
    return json({ changed: true, ...(await load()) });
  } catch (e) {
    if (e instanceof Bad) return json({ error: e.message }, 400);
    console.error(e);
    return json({ error: 'Não foi possível acessar o banco de dados. Confira TURSO_DATABASE_URL e TURSO_AUTH_TOKEN.' }, 502);
  }
};

export const config = { path: '/api' };
