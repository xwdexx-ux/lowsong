// lowsong: раздаёт index.html и ведёт онлайн, роли и админку через WebSocket.
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto'), zlib = require('zlib');
const { WebSocketServer } = require('ws');

const OWNER_KEY = process.env.OWNER_KEY || '';
const OWNER_NICK = String(process.env.OWNER_NICK || ''); // ник владельца: другие его занять не могут
const normNick = x => String(x).toLowerCase().replace(/[^\p{L}\p{N}]/gu, '');
const ROLES_FILE = path.join(__dirname, 'roles.json');
let roles = {}; // хэш токена -> 'owner' | 'admin'
try { roles = JSON.parse(fs.readFileSync(ROLES_FILE, 'utf8')); } catch (e) {}
const saveRoles = () => {
  try { fs.writeFileSync(ROLES_FILE, JSON.stringify(roles)); } catch (e) {}
  if (mongoOn()) kvCol().then(c => c.updateOne({ _id: 'roles' }, { $set: { v: roles } }, { upsert: true })).catch(e => console.log('roles db error:', e.message));
};
async function loadRoles() { // роли админов и владельца берём из Atlas, чтобы они не пропадали после перезапуска
  if (!mongoOn()) return;
  try { const d = await (await kvCol()).findOne({ _id: 'roles' }); if (d && d.v && typeof d.v === 'object') roles = { ...roles, ...d.v }; console.log('mongo: ok, roles ' + Object.keys(roles).length); }
  catch (e) { console.log('mongo error:', e.message); }
}

// Ники: кто первым занял ник, тот им владеет. Хранится в Upstash Redis (бесплатно); без него в файле nicks.json (на Render он сбрасывается)
const UP_URL = (process.env.UPSTASH_REDIS_REST_URL || '').replace(/\/$/, ''), UP_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN || '';
const NICKS_FILE = path.join(__dirname, 'nicks.json');
let nicksLocal = {}; // нормализованный ник -> хэш владельца
try { nicksLocal = JSON.parse(fs.readFileSync(NICKS_FILE, 'utf8')); } catch (e) {}
// MongoDB Atlas (бесплатный M0): если задан MONGODB_URI, ники, премиум, Pro и роли хранятся там и переживают перезапуски Render. Без него работает Upstash, а без обоих файлы
const MONGO_URI = process.env.MONGODB_URI || '', mongoOn = () => !!MONGO_URI;
let mcolP = null;
function kvCol() {
  if (!mcolP) mcolP = (async () => {
    const { MongoClient } = require('mongodb');
    const c = new MongoClient(MONGO_URI, { serverSelectionTimeoutMS: 8000 }); await c.connect();
    return c.db(process.env.MONGODB_DB || 'lowsong').collection('kv');
  })().catch(e => { mcolP = null; throw e; });
  return mcolP;
}
const redis = async cmd => {
  const r = await fetch(UP_URL, { method: 'POST', headers: { Authorization: 'Bearer ' + UP_TOKEN, 'content-type': 'application/json' }, body: JSON.stringify(cmd) });
  const j = await r.json(); if (j.error) throw new Error(j.error); return j.result;
};
async function claimNick(nn, h) { // true: ник твой, false: занят другим
  if (mongoOn()) {
    try {
      const c = await kvCol();
      try { await c.insertOne({ _id: 'nick:' + nn, v: h }); } catch (e) { if (e.code !== 11000) throw e; const d = await c.findOne({ _id: 'nick:' + nn }); if (!d || d.v !== h) return false; }
      const old = await c.findOneAndUpdate({ _id: 'hnick:' + h }, { $set: { v: nn } }, { upsert: true, returnDocument: 'before' });
      if (old && old.v && old.v !== nn) await c.deleteOne({ _id: 'nick:' + old.v, v: h }); // прежний ник освобождается
      return true;
    } catch (e) { console.log('nick db error:', e.message); return true; }
  }
  if (UP_URL && UP_TOKEN) {
    try {
      if ((await redis(['SET', 'nick:' + nn, h, 'NX'])) !== 'OK' && (await redis(['GET', 'nick:' + nn])) !== h) return false;
      const old = await redis(['GETSET', 'hnick:' + h, nn]);
      if (old && old !== nn) await redis(['DEL', 'nick:' + old]); // прежний ник освобождается
      return true;
    } catch (e) { console.log('nick db error:', e.message); return true; } // база не ответила: не блокируем вход
  }
  if (nicksLocal[nn] && nicksLocal[nn] !== h) return false;
  for (const k of Object.keys(nicksLocal)) if (nicksLocal[k] === h && k !== nn) delete nicksLocal[k];
  nicksLocal[nn] = h;
  try { fs.writeFileSync(NICKS_FILE, JSON.stringify(nicksLocal)); } catch (e) {}
  return true;
}
async function releaseNick(h) { // выход из аккаунта: ник снова свободен
  if (mongoOn()) {
    try {
      const c = await kvCol(), d = await c.findOne({ _id: 'hnick:' + h });
      if (d && d.v) await c.deleteOne({ _id: 'nick:' + d.v, v: h });
      await c.deleteOne({ _id: 'hnick:' + h });
    } catch (e) { console.log('nick db error:', e.message); }
    return;
  }
  if (UP_URL && UP_TOKEN) {
    try {
      const nn = await redis(['GET', 'hnick:' + h]);
      if (nn && (await redis(['GET', 'nick:' + nn])) === h) await redis(['DEL', 'nick:' + nn]);
      await redis(['DEL', 'hnick:' + h]);
    } catch (e) { console.log('nick db error:', e.message); }
    return;
  }
  let ch = false;
  for (const k of Object.keys(nicksLocal)) if (nicksLocal[k] === h) { delete nicksLocal[k]; ch = true; }
  if (ch) try { fs.writeFileSync(NICKS_FILE, JSON.stringify(nicksLocal)); } catch (e) {}
}
const hash = t => crypto.createHash('sha256').update(String(t)).digest('hex');
const keyOk = k => !!OWNER_KEY && typeof k === 'string' && k.length > 0 && crypto.timingSafeEqual(Buffer.from(hash(k)), Buffer.from(hash(OWNER_KEY)));

// ---------- Премиум: 30 дней за 150 Telegram Stars. Доступ к Студии. Хранится по хэшу анонимного токена (аккаунтов нет) ----------
const BOT_TOKEN = process.env.BOT_TOKEN || '';
let BOT_USER = String(process.env.BOT_USERNAME || '').replace(/^@/, '');
const BASE_URL = (process.env.BASE_URL || process.env.RENDER_EXTERNAL_URL || '').replace(/\/$/, '');
const SUPPORT = process.env.SUPPORT_CONTACT || '';   // например @username: кому писать при проблемах с оплатой
const OWNER_TG_ID = process.env.OWNER_TG_ID || '';   // твой Telegram id: бот будет присылать уведомления об оплатах (необязательно)
const PREMIUM_STARS = 150, PREMIUM_DAYS = 30, DAY = 86400000;
const PRO_STARS = 50, PRO_DAYS = 30, AI_FREE_LIMIT = 40, AI_PRO_LIMIT = 200; // lowsong AI Pro: больше сообщений и умнее модель
const PREM_FILE = path.join(__dirname, 'premium.json');
let premLocal = {}; // запасной вариант без Redis (на Render файл сбрасывается)
try { premLocal = JSON.parse(fs.readFileSync(PREM_FILE, 'utf8')); } catch (e) {}
const premCache = new Map(); // pid -> до какого времени (мс), для синхронных проверок
const pid = h => h.slice(0, 48);
const redisOn = () => !!(UP_URL && UP_TOKEN);
async function kvGet(k) {
  if (mongoOn()) { try { const d = await (await kvCol()).findOne({ _id: k }); return Number(d && d.v) || 0; } catch (e) { console.log('premium db error:', e.message); } }
  if (redisOn()) { try { return Number(await redis(['GET', k])) || 0; } catch (e) { console.log('premium db error:', e.message); } }
  return premLocal[k] || 0;
}
async function kvSet(k, v) {
  if (v > 0) premLocal[k] = v; else delete premLocal[k];
  try { fs.writeFileSync(PREM_FILE, JSON.stringify(premLocal)); } catch (e) {}
  if (mongoOn()) { try { const c = await kvCol(); if (v > 0) await c.updateOne({ _id: k }, { $set: { v } }, { upsert: true }); else await c.deleteOne({ _id: k }); } catch (e) { console.log('premium db error:', e.message); } return; }
  if (redisOn()) { try { await redis(v > 0 ? ['SET', k, String(v)] : ['DEL', k]); } catch (e) { console.log('premium db error:', e.message); } }
}
async function getPremium(p) { const v = await kvGet('prem:' + p); premCache.set(p, v); return v; }
async function setPremium(p, until) { premCache.set(p, until); await kvSet('prem:' + p, until); }
async function addPremium(p, days) { // продлевает от текущего конца, если премиум ещё действует
  const until = Math.max(Date.now(), await getPremium(p)) + days * DAY;
  await setPremium(p, until); return until;
}
const isPrem = p => (premCache.get(p) || 0) > Date.now();
// lowsong AI Pro: хранится так же, как premium, под ключом pro:<pid>
const proCache = new Map();
async function getPro(p) { const v = await kvGet('pro:' + p); proCache.set(p, v); return v; }
async function setPro(p, until) { proCache.set(p, until); await kvSet('pro:' + p, until); }
async function addPro(p, days) { const until = Math.max(Date.now(), await getPro(p)) + days * DAY; await setPro(p, until); return until; }
const isProNow = p => (proCache.get(p) || 0) > Date.now();
async function aiTier(h) { // staff: владелец и админы (у них всё включено), pro: оплатил, free: остальные
  if (['owner', 'admin'].includes(roles[h])) return 'staff';
  const p = pid(h); // значение уже в кэше после входа (hello/sync) и оплаты: лишний запрос в Redis на каждое сообщение не нужен
  return (proCache.has(p) ? proCache.get(p) : await getPro(p)) > Date.now() ? 'pro' : 'free';
}
async function hasStudio(h) { const p = pid(h); return ['owner', 'admin'].includes(roles[h]) || (premCache.has(p) ? premCache.get(p) : await getPremium(p)) > Date.now(); }
const json = (res, code, o) => { res.writeHead(code, { 'Content-Type': 'application/json' }); res.end(JSON.stringify(o)); };

// Бот: /start, оплата Stars, /paysupport. Оплата идёт в боте, сайт только открывает ссылку на бота.
const tg = async (method, body) => {
  const r = await fetch('https://api.telegram.org/bot' + BOT_TOKEN + '/' + method, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body || {}) });
  const j = await r.json(); if (!j.ok) throw new Error(method + ': ' + j.description); return j.result;
};
const say = (chat, text, extra) => tg('sendMessage', { chat_id: chat, text, ...extra }).catch(e => console.log('tg error:', e.message));
const TXT = {
  ru: {
    hello: 'lowsong: басс-буст и студия видео.\n\nПремиум даёт Студию: видео со своим текстом поверх любимого трека. Купить его можно на сайте, в карточке «Premium».',
    open: 'Открыть lowsong',
    invTitle: 'lowsong Premium', invDesc: '30 дней доступа к Студии: видео со своим текстом поверх трека.', invLabel: 'Premium · 30 дней',
    paid: d => 'Оплата прошла. Премиум активен до ' + d + '. Вернись на сайт: Студия уже открыта.',
    restored: d => 'Премиум восстановлен на этом устройстве, он действует до ' + d + '.',
    nothing: 'Не нашёл активного премиума, оплаченного с этого Telegram-аккаунта.',
    support: 'Если оплата прошла, а премиум не появился, или нужен возврат: напиши ' + (SUPPORT || 'владельцу сайта') + ' и приложи скриншот оплаты. Возврат Stars делает владелец.',
    fail: 'Не получилось. Попробуй ещё раз с сайта.',
    invTitleP: 'lowsong AI Pro', invDescP: '30 дней lowsong AI Pro: больше сообщений и более умная модель.', invLabelP: 'AI Pro · 30 дней',
    paidP: d => 'Оплата прошла. lowsong AI Pro активен до ' + d + '. Вернись на сайт: ИИ уже стал умнее.',
    restoredP: d => 'lowsong AI Pro восстановлен на этом устройстве, он действует до ' + d + '.',
    nothingP: 'Не нашёл активного lowsong AI Pro, оплаченного с этого Telegram-аккаунта.'
  },
  en: {
    hello: 'lowsong: bass boost and a video studio.\n\nPremium unlocks the Studio: make videos with your own text over your favorite track. Buy it on the site, in the “Premium” card.',
    open: 'Open lowsong',
    invTitle: 'lowsong Premium', invDesc: '30 days of Studio access: videos with your own text over your track.', invLabel: 'Premium · 30 days',
    paid: d => 'Payment received. Premium is active until ' + d + '. Go back to the site: the Studio is unlocked.',
    restored: d => 'Premium restored on this device. It is valid until ' + d + '.',
    nothing: 'I could not find active premium paid from this Telegram account.',
    support: 'If you paid but premium did not appear, or you need a refund: message ' + (SUPPORT || 'the site owner') + ' with a screenshot of the payment. Refunds are made by the owner.',
    fail: 'Something went wrong. Try again from the site.',
    invTitleP: 'lowsong AI Pro', invDescP: '30 days of lowsong AI Pro: more messages and a smarter model.', invLabelP: 'AI Pro · 30 days',
    paidP: d => 'Payment received. lowsong AI Pro is active until ' + d + '. Go back to the site: the AI is smarter now.',
    restoredP: d => 'lowsong AI Pro restored on this device. It is valid until ' + d + '.',
    nothingP: 'I could not find active lowsong AI Pro paid from this Telegram account.'
  }
};
const paidSeen = new Set();
async function onUpdate(u) {
  if (u.pre_checkout_query) { // Telegram ждёт ответ в течение 10 секунд
    const q = u.pre_checkout_query, pl0 = q.invoice_payload || '', want = /^prem:[0-9a-f]{48}$/.test(pl0) ? PREMIUM_STARS : /^pro:[0-9a-f]{48}$/.test(pl0) ? PRO_STARS : 0, ok = !!want && q.currency === 'XTR' && q.total_amount === want;
    return tg('answerPreCheckoutQuery', ok ? { pre_checkout_query_id: q.id, ok: true } : { pre_checkout_query_id: q.id, ok: false, error_message: 'Invalid payment' }).catch(e => console.log('tg error:', e.message));
  }
  const m = u.message; if (!m || !m.chat) return;
  const L = TXT[String((m.from || {}).language_code || '').startsWith('ru') ? 'ru' : 'en'];
  const dateOf = ms => new Date(ms).toLocaleDateString(L === TXT.ru ? 'ru-RU' : 'en-GB');
  const site = BASE_URL ? { reply_markup: { inline_keyboard: [[{ text: L.open, url: BASE_URL }]] } } : {};
  if (m.successful_payment) {
    const sp = m.successful_payment, id = sp.telegram_payment_charge_id;
    if (!/^(prem|pro):[0-9a-f]{48}$/.test(sp.invoice_payload || '') || paidSeen.has(id)) return;
    paidSeen.add(id);
    if (mongoOn()) { try { await (await kvCol()).insertOne({ _id: 'pay:' + id, v: 1, p: sp.invoice_payload, tg: m.from.id, at: Date.now() }); } catch (e) { if (e.code === 11000) return; console.log('pay db error:', e.message); } }
    else if (redisOn()) { try { if ((await redis(['SET', 'pay:' + id, JSON.stringify({ p: sp.invoice_payload, tg: m.from.id, at: Date.now() }), 'NX'])) !== 'OK') return; } catch (e) {} }
    const isP = sp.invoice_payload.startsWith('pro:'), p = sp.invoice_payload.split(':')[1];
    const until = isP ? await addPro(p, PRO_DAYS) : await addPremium(p, PREMIUM_DAYS);
    const tk = (isP ? 'tgpro:' : 'tgprem:') + m.from.id, prev = await kvGet(tk); await kvSet(tk, Math.max(prev, until)); // чтобы можно было восстановить на другом устройстве
    console.log((isP ? 'pro' : 'premium') + ' paid:', p.slice(0, 6), 'tg', m.from.id, 'charge', id);
    broadcast();
    if (OWNER_TG_ID) say(OWNER_TG_ID, 'Оплата' + (isP ? ' AI Pro' : '') + ': ' + (isP ? PRO_STARS : PREMIUM_STARS) + ' Stars от ' + (m.from.username ? '@' + m.from.username : m.from.id) + '\nдля id ' + p.slice(0, 6) + '\ncharge id: ' + id);
    return say(m.chat.id, (isP ? L.paidP : L.paid)(dateOf(until)), site);
  }
  const text = String(m.text || '');
  if (text.startsWith('/paysupport')) {
    if (OWNER_TG_ID) say(OWNER_TG_ID, '/paysupport от ' + (m.from.username ? '@' + m.from.username : m.from.id));
    return say(m.chat.id, L.support);
  }
  if (text.startsWith('/start')) {
    const par = text.split(/\s+/)[1] || '', mm = /^(p?)([br])_([0-9a-f]{48})$/.exec(par);
    if (mm) {
      const isP = mm[1] === 'p';
      if (mm[2] === 'b') { // купить
        return tg('sendInvoice', { chat_id: m.chat.id, title: isP ? L.invTitleP : L.invTitle, description: isP ? L.invDescP : L.invDesc, payload: (isP ? 'pro:' : 'prem:') + mm[3], currency: 'XTR', prices: [{ label: isP ? L.invLabelP : L.invLabel, amount: isP ? PRO_STARS : PREMIUM_STARS }] })
          .catch(e => { console.log('tg error:', e.message); say(m.chat.id, L.fail); });
      }
      // восстановить на новом токене
      const until = await kvGet((isP ? 'tgpro:' : 'tgprem:') + m.from.id);
      if (until <= Date.now()) return say(m.chat.id, isP ? L.nothingP : L.nothing);
      if (isP) { if (until > await getPro(mm[3])) await setPro(mm[3], until); } else if (until > await getPremium(mm[3])) await setPremium(mm[3], until);
      broadcast();
      return say(m.chat.id, (isP ? L.restoredP : L.restored)(dateOf(until)), site);
    }
  }
  return say(m.chat.id, L.hello, site);
}
async function startBot() {
  if (!BOT_TOKEN) return console.log('BOT_TOKEN не задан: бот и оплата выключены');
  try {
    const me = await tg('getMe'); BOT_USER = BOT_USER || me.username;
    await tg('setMyCommands', { commands: [{ command: 'start', description: 'Start' }, { command: 'paysupport', description: 'Payment help' }] }).catch(() => {});
    if (BASE_URL) { // вебхук: Telegram сам будит сервер на Render
      await tg('setWebhook', { url: BASE_URL + '/tg', secret_token: hash(BOT_TOKEN).slice(0, 32), allowed_updates: ['message', 'pre_checkout_query'] });
      return console.log('bot @' + BOT_USER + ': webhook ' + BASE_URL + '/tg');
    }
    await tg('deleteWebhook'); console.log('bot @' + BOT_USER + ': polling');
    let off = 0;
    for (;;) {
      try {
        const ups = await tg('getUpdates', { offset: off, timeout: 30, allowed_updates: ['message', 'pre_checkout_query'] });
        for (const u of ups) { off = u.update_id + 1; try { await onUpdate(u); } catch (e) { console.log('bot error:', e.message); } }
      } catch (e) { console.log('poll error:', e.message); await new Promise(r => setTimeout(r, 5000)); }
    }
  } catch (e) { console.log('bot start error:', e.message); }
}
// Поиск треков: каталог iTunes (30-секундные превью), всё идёт через сервер, чтобы не упираться в CORS
const searchHits = new Map();
const ipOf = req => String(req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();
function limited(req, max) {
  const ip = ipOf(req), now = Date.now();
  if (searchHits.size > 5000) searchHits.clear();
  const h = (searchHits.get(ip) || []).filter(t => now - t < 60000);
  if (h.length >= max) return true;
  searchHits.set(ip, [...h, now]); return false;
}
// ---- ссылки: TikTok / YouTube / SoundCloud / Spotify -> трек для встроенного плеера
const OEM = { yt: 'https://www.youtube.com/oembed?format=json&url=', sc: 'https://soundcloud.com/oembed?format=json&url=', sp: 'https://open.spotify.com/oembed?url=', tt: 'https://www.tiktok.com/oembed?url=' };
const UA = 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36';
function tikMusic(html) { // из страницы TikTok берём музыку ролика: название, исполнитель, обложка, ссылка на звук
  const i = html.indexOf('"music":{'); if (i < 0) return null;
  let d = 0, j = i + 8, inS = false;
  for (; j < html.length; j++) { const c = html[j]; if (inS) { if (c === '\\') j++; else if (c === '"') inS = false; } else if (c === '"') inS = true; else if (c === '{') d++; else if (c === '}' && --d === 0) break; }
  try {
    const m = JSON.parse(html.slice(i + 8, j + 1)), pu = m.playUrl, url = typeof pu === 'string' ? pu : (pu && pu.UrlList && pu.UrlList[0]) || '';
    return { title: String(m.title || ''), author: String(m.authorName || ''), original: !!m.original, cover: String(m.coverLarge || m.coverMedium || m.coverThumb || ''), audio: /^https:\/\//.test(url) ? url : '' };
  } catch (e) { return null; }
}
// Распознавание по звуку (как Shazam): нужен ключ AUDD_API_TOKEN с audd.io. Без ключа работает как раньше
const AUDD = process.env.AUDD_API_TOKEN || '', recCache = new Map();
async function itunesCover(title, artist) { // обложка альбома из бесплатного каталога iTunes
  try {
    const r = await fetch('https://itunes.apple.com/search?entity=song&limit=1&term=' + encodeURIComponent(artist + ' ' + title), { signal: AbortSignal.timeout(6000) });
    const a = ((await r.json()).results || [])[0]; return a && a.artworkUrl100 ? a.artworkUrl100.replace(/\d+x\d+bb/, '600x600bb') : '';
  } catch (e) { return ''; }
}
async function recognize(audioUrl) {
  if (!AUDD || !audioUrl) return null;
  try {
    const r = await fetch('https://api.audd.io/', { method: 'POST', body: new URLSearchParams({ api_token: AUDD, url: audioUrl, return: 'apple_music,spotify' }), signal: AbortSignal.timeout(20000) });
    const d = (await r.json()).result; if (!d || !d.title) return null;
    const am = d.apple_music && d.apple_music.artwork && d.apple_music.artwork.url, sp = d.spotify && d.spotify.album && d.spotify.album.images && d.spotify.album.images[0] && d.spotify.album.images[0].url;
    return { title: String(d.title), author: String(d.artist || ''), cover: (am ? am.replace('{w}', '600').replace('{h}', '600') : '') || sp || '' };
  } catch (e) { return null; }
}
async function resolve(raw) {
  let u; try { u = new URL(String(raw).trim()); } catch (e) { return null; }
  if (!/^https?:$/.test(u.protocol)) return null;
  const h = u.hostname.toLowerCase(); let type = '', ref = '', m;
  if (/(^|\.)youtu\.be$/.test(h)) { type = 'yt'; ref = u.pathname.slice(1); }
  else if (/(^|\.)youtube\.com$/.test(h)) { type = 'yt'; ref = u.searchParams.get('v') || ((m = u.pathname.match(/\/(?:shorts|embed|live)\/([\w-]+)/)) && m[1]) || ''; }
  else if (/(^|\.)soundcloud\.com$/.test(h)) { type = 'sc'; ref = u.href; }
  else if (/(^|\.)spotify\.com$/.test(h) && (m = u.pathname.match(/\/(track|album|playlist|episode)\/(\w+)/))) { type = 'sp'; ref = m[1] + '/' + m[2]; }
  else if (/(^|\.)tiktok\.com$/.test(h)) { type = 'tt'; ref = ((m = u.pathname.match(/\/video\/(\d+)/)) && m[1]) || ''; }
  if (!type) return null;
  let meta = {};
  try { const r = await fetch(OEM[type] + encodeURIComponent(u.href), { signal: AbortSignal.timeout(8000) }); if (r.ok) meta = await r.json(); } catch (e) {}
  let music = null;
  if (type === 'tt') {
    try {
      const r = await fetch(u.href, { headers: { 'user-agent': UA, 'accept-language': 'en-US,en;q=0.9' }, signal: AbortSignal.timeout(9000) });
      music = tikMusic(await r.text());
      if (!ref) { const mm = r.url.match(/\/video\/(\d+)/); if (mm) ref = mm[1]; }
    } catch (e) {}
    if (!ref) ref = String(meta.embed_product_id || ''); // короткие ссылки vm.tiktok.com тоже работают
  }
  if (!/^[\w\-./:%?=&]+$/.test(ref)) return null;
  const tr = { id: crypto.randomBytes(5).toString('hex'), type, ref, url: u.href, title: String(meta.title || '').slice(0, 200), author: String(meta.author_name || '').slice(0, 80), thumb: type === 'yt' ? 'https://i.ytimg.com/vi/' + ref + '/mqdefault.jpg' : (/^https:\/\//.test(meta.thumbnail_url || '') ? String(meta.thumbnail_url).slice(0, 1500) : '') };
  if (music) { // для TikTok: название и обложка песни, а не ролика
    if (music.title) tr.title = music.title.slice(0, 200); if (music.author) tr.author = music.author.slice(0, 80);
    if (/^https:\/\//.test(music.cover)) tr.thumb = music.cover.slice(0, 1500); if (music.audio) tr.au = music.audio.slice(0, 2000);
  }
  if (type === 'tt' && music && music.audio && (music.original || !music.title)) { // «оригинальный звук»: узнаём, какая это песня
    let rec = recCache.get(ref);
    if (rec === undefined) { rec = await recognize(music.audio); if (rec && !rec.cover) rec.cover = await itunesCover(rec.title, rec.author); if (recCache.size > 500) recCache.clear(); recCache.set(ref, rec); }
    if (rec) { tr.title = rec.title.slice(0, 200); tr.author = rec.author.slice(0, 80); if (/^https:\/\//.test(rec.cover)) tr.thumb = rec.cover.slice(0, 1500); }
  }
  return tr;
}
async function resolveLink(req, res) {
  const out = (code, o) => { res.writeHead(code, { 'Content-Type': 'application/json' }); res.end(JSON.stringify(o)); };
  if (limited(req, 30)) return out(429, { error: 'limit' });
  const t = await resolve(new URL(req.url, 'http://x').searchParams.get('url') || '');
  return t ? out(200, { track: t }) : out(400, { error: 'bad link' });
}

// Поиск песен и исполнителей: каталог iTunes (бесплатно, без ключа), играет 30-секундный фрагмент. Ищем в магазинах US и RU
// Полные песни: поиск по YouTube (официальный API, нужен бесплатный ключ YOUTUBE_API_KEY), играют через встроенный плеер YouTube
const YT_KEY = process.env.YOUTUBE_API_KEY || '', ytCache = new Map();
const unesc = s => String(s || '').replace(/&amp;/g, '&').replace(/&#39;/g, "'").replace(/&quot;/g, '"').replace(/&lt;/g, '<').replace(/&gt;/g, '>');
async function ytSearch(q) {
  const key = q.toLowerCase(), hit = ytCache.get(key); if (hit && Date.now() - hit.at < 3600000) return hit.v; // повторный запрос не тратит дневной лимит
  const r = await fetch('https://www.googleapis.com/youtube/v3/search?part=snippet&type=video&videoCategoryId=10&videoEmbeddable=true&maxResults=20&q=' + encodeURIComponent(q) + '&key=' + YT_KEY, { signal: AbortSignal.timeout(8000) });
  const j = await r.json(); if (!r.ok) throw new Error((j.error && j.error.message) || 'youtube');
  const v = (j.items || []).filter(i => i.id && /^[\w-]{6,20}$/.test(i.id.videoId || '')).map(i => ({ type: 'yt', ref: i.id.videoId, url: 'https://www.youtube.com/watch?v=' + i.id.videoId, title: unesc(i.snippet.title).slice(0, 200), topic: / - Topic$/.test(i.snippet.channelTitle || ''), author: unesc(i.snippet.channelTitle).replace(/ - Topic$/, '').slice(0, 80), thumb: 'https://i.ytimg.com/vi/' + i.id.videoId + '/mqdefault.jpg' }));
  if (ytCache.size > 300) ytCache.clear(); ytCache.set(key, { at: Date.now(), v }); return v;
}
async function searchSongs(req, res) {
  const out = (code, o) => { res.writeHead(code, { 'Content-Type': 'application/json' }); res.end(JSON.stringify(o)); };
  if (limited(req, 40)) return out(429, { error: 'limit' });
  const q = (new URL(req.url, 'http://x').searchParams.get('q') || '').trim().slice(0, 100);
  if (!q) return out(200, { tracks: [] });
  const byA = new URL(req.url, 'http://x').searchParams.get('artist') === '1'; // страница исполнителя: ищем именно по имени исполнителя, больше песен
  const one = cc => fetch('https://itunes.apple.com/search?media=music&entity=song&limit=' + (byA ? 50 : 25) + (byA ? '&attribute=artistTerm' : '') + '&country=' + cc + '&term=' + encodeURIComponent(q), { signal: AbortSignal.timeout(8000) }).then(r => r.json()).then(j => j.results || []).catch(() => null);
  const [us, ru] = await Promise.all([one('US'), one('RU')]);
  if (us === null && ru === null) return out(502, { error: 'search' });
  const seen = new Set(), tracks = [];
  for (const a of [...(us || []), ...(ru || [])]) {
    if (!a.trackId || seen.has(a.trackId) || !/^https:\/\//.test(a.previewUrl || '')) continue; seen.add(a.trackId);
    tracks.push({ type: 'it', ref: String(a.trackId), url: String(a.trackViewUrl || '').slice(0, 500), title: String(a.trackName || '').slice(0, 200), author: String(a.artistName || '').slice(0, 80),
      thumb: String(a.artworkUrl100 || '').replace(/\d+x\d+bb/, '600x600bb').slice(0, 500), au: a.previewUrl, e: a.trackExplicitness === 'explicit' ? 1 : 0, q: (String(a.artistName || '') + ' ' + String(a.trackName || '')).slice(0, 150) });
  }
  out(200, { tracks: tracks.slice(0, byA ? 70 : 40), full: !!YT_KEY });
}
// Нашли песню в каталоге: ищем для неё полную версию на YouTube (одна проверка на песню, дальше она запоминается в библиотеке)
async function matchSong(req, res) {
  const out = (code, o) => { res.writeHead(code, { 'Content-Type': 'application/json' }); res.end(JSON.stringify(o)); };
  if (!YT_KEY) return out(404, { error: 'nokey' });
  if (limited(req, 20)) return out(429, { error: 'limit' });
  const q = (new URL(req.url, 'http://x').searchParams.get('q') || '').trim().slice(0, 150); if (!q) return out(400, { error: 'q' });
  try { const v = await ytSearch(q + ' audio'), best = v.find(x => x.topic) || v[0]; return best ? out(200, { track: best }) : out(404, { error: 'none' }); }
  catch (e) { console.log('youtube match error:', e.message); return out(502, { error: 'yt' }); }
}
const fileCache = new Map(); // имя -> { m: mtime, raw, gz }
function sendCached(req, res, name, type, cc) {
  const fp = path.join(__dirname, name), bad = () => { res.writeHead(500); res.end(name + ' not found'); };
  fs.stat(fp, (e, st) => {
    if (e) return bad();
    const go = ent => {
      const h = { 'Content-Type': type, 'Cache-Control': cc, Vary: 'Accept-Encoding' };
      if (/\bgzip\b/.test(req.headers['accept-encoding'] || '')) { h['Content-Encoding'] = 'gzip'; res.writeHead(200, h); res.end(ent.gz); } else { res.writeHead(200, h); res.end(ent.raw); }
    };
    const hit = fileCache.get(name);
    if (hit && hit.m === st.mtimeMs) return go(hit);
    fs.readFile(fp, (err, raw) => { if (err) return bad(); const ent = { m: st.mtimeMs, raw, gz: zlib.gzipSync(raw, { level: 9 }) }; fileCache.set(name, ent); go(ent); });
  });
}
const APP_FILES = { '/inter-light.woff': 'font/woff', '/manifest.webmanifest': 'application/manifest+json', '/sw.js': 'application/javascript; charset=utf-8',
  '/icon-192.png': 'image/png', '/icon-512.png': 'image/png', '/apple-touch-icon.png': 'image/png' };
const server = http.createServer((req, res) => {
  if (req.url === '/health') return res.end('ok');
  const pth = req.url.split('?')[0];
  if (pth === '/api/resolve') return resolveLink(req, res);
  if (pth === '/api/search') return searchSongs(req, res);
  if (pth === '/api/match') return matchSong(req, res);
  const file = req.url.split('?')[0], type = APP_FILES[file];
  if (type) return fs.readFile(path.join(__dirname, file.slice(1)), (err, data) => {
    if (err) { res.writeHead(404); return res.end('not found'); }
    res.writeHead(200, { 'Content-Type': type, 'Cache-Control': file === '/sw.js' ? 'no-cache' : 'public, max-age=86400' });
    res.end(data);
  });
  sendCached(req, res, 'index.html', 'text/html; charset=utf-8', 'no-cache');
});

const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 4096 });
const clients = new Map(); // ws -> { h, id, name, since }
const banned = new Map();  // хэш -> до какого времени бан
const roleOf = h => roles[h] || 'user';
const send = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };
const online = () => new Set([...clients.values()].map(c => c.h)).size;

function broadcast() {
  const now = Date.now(), n = online();
  const list = [...clients.values()].map(c => ({ id: c.id, name: c.name, role: roleOf(c.h), prem: isPrem(pid(c.h)), pro: isProNow(pid(c.h)), age: Math.round((now - c.since) / 1000) }));
  for (const w of wss.clients) send(w, { t: 'count', n });
  for (const [ws, c] of clients) {
    const role = roleOf(c.h);
    send(ws, { t: 'me', id: c.id, role, name: c.name, premium: premCache.get(pid(c.h)) || 0, pro: proCache.get(pid(c.h)) || 0 });
    if (role !== 'user') send(ws, { t: 'users', list });
  }
}

wss.on('connection', ws => {
  ws.alive = true; ws.fails = 0;
  ws.on('pong', () => { ws.alive = true; });
  send(ws, { t: 'count', n: online() });

  ws.on('message', async raw => {
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    if (!m || typeof m !== 'object') return;
    const c = clients.get(ws);

    if (m.t === 'hello') {
      if (typeof m.token !== 'string' || m.token.length < 20 || m.token.length > 200) return;
      const h = hash(m.token);
      if ((banned.get(h) || 0) > Date.now()) { send(ws, { t: 'kicked' }); return ws.close(); }
      if (m.key && ws.fails < 5) { // ключ владельца, запомненный на устройстве: вход без повторного ввода после обновления
        if (keyOk(m.key)) { if (roles[h] !== 'owner') { roles[h] = 'owner'; saveRoles(); } }
        else { ws.fails++; send(ws, { t: 'authfail' }); }
      }
      const id = h.slice(0, 6);
      const given = String(m.name || '').replace(/[<>]/g, '').trim().slice(0, 20), nn = normNick(given);
      let name = given || 'гость-' + id.slice(0, 3);
      if (given && !nn) name = 'гость-' + id.slice(0, 3);
      else if (nn) {
        const ok = normNick(OWNER_NICK) === nn ? roles[h] === 'owner' : await claimNick(nn, h);
        if (!ok) { name = 'гость-' + id.slice(0, 3); send(ws, { t: 'nickTaken' }); }
      }
      if (ws.readyState !== 1) return;
      await Promise.all([getPremium(pid(h)), getPro(pid(h))]);
      if (ws.readyState !== 1) return;
      clients.set(ws, { h, id, name, since: Date.now() });
      return broadcast();
    }
    if (!c) return;
    if (m.t === 'logout') {
      await releaseNick(c.h);
      if (roles[c.h]) { delete roles[c.h]; saveRoles(); }
      clients.delete(ws); send(ws, { t: 'loggedout' }); return broadcast();
    }
    if (m.t === 'sync') { await Promise.all([getPremium(pid(c.h)), getPro(pid(c.h))]); return broadcast(); } // сайт вернулся из Telegram: обновить премиум
    const role = roleOf(c.h);

    if (m.t === 'auth') { // вход владельца по ключу из переменной OWNER_KEY
      if (!OWNER_KEY || ws.fails >= 5) return send(ws, { t: 'authfail' });
      if (crypto.timingSafeEqual(Buffer.from(hash(m.key)), Buffer.from(hash(OWNER_KEY)))) { roles[c.h] = 'owner'; saveRoles(); return broadcast(); }
      ws.fails++; return send(ws, { t: 'authfail' });
    }
    if (role === 'user') return; // дальше только админы и владелец

    const target = () => [...clients.entries()].find(([, x]) => x.id === m.id);

    if (m.t === 'notice') {
      const text = String(m.text || '').trim().slice(0, 200);
      if (text) for (const w of wss.clients) send(w, { t: 'notice', text, from: c.name });
    } else if (m.t === 'role' && role === 'owner') {
      const tg = target(); if (!tg || roleOf(tg[1].h) === 'owner') return;
      if (m.role === 'admin') roles[tg[1].h] = 'admin'; else delete roles[tg[1].h];
      saveRoles(); broadcast();
    } else if (m.t === 'grant' && role === 'owner') { // выдать премиум (days > 0 добавляет дни) или снять (days = 0)
      const tg2 = target(); if (!tg2 || roleOf(tg2[1].h) === 'owner') return;
      const p = pid(tg2[1].h), days = Math.round(Number(m.days));
      if (m.kind === 'pro') { if (days === 0) await setPro(p, 0); else if (days > 0 && days <= 3650) await addPro(p, days); else return; }
      else if (days === 0) await setPremium(p, 0); else if (days > 0 && days <= 3650) await addPremium(p, days); else return;
      broadcast();
    } else if (m.t === 'kick') {
      const tg = target(); if (!tg) return;
      const th = tg[1].h, tr = roleOf(th);
      if (th === c.h || tr === 'owner' || (tr === 'admin' && role !== 'owner')) return;
      banned.set(th, Date.now() + 10 * 60 * 1000);
      for (const [w, x] of clients) if (x.h === th) { send(w, { t: 'kicked' }); w.close(); }
    }
  });

  ws.on('close', () => { clients.delete(ws); broadcast(); });
});

setInterval(() => wss.clients.forEach(w => { if (!w.alive) return w.terminate(); w.alive = false; w.ping(); }), 30000);

const PORT = process.env.PORT || 3000;
loadRoles().then(() => server.listen(PORT, '0.0.0.0', () => {
  console.log('lowsong on :' + PORT);
  if (BASE_URL && process.env.KEEP_ALIVE === '1') setInterval(() => fetch(BASE_URL + '/health').catch(() => {}), 10 * 60 * 1000); // KEEP_ALIVE=1: не даём серверу уснуть
}));
