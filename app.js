/* Voteiro — página ligada ao Firestore. As regras de negócio estão em core.js; a trava de acesso está nas regras do banco. */
import { initializeApp } from "https://www.gstatic.com/firebasejs/10.12.2/firebase-app.js";
import { initializeFirestore, doc, collection, onSnapshot, runTransaction, serverTimestamp, writeBatch, setDoc, updateDoc, getDoc, Timestamp, query, orderBy, limit }
  from "https://www.gstatic.com/firebasejs/10.12.2/firebase-firestore.js";
import { getAuth, signInWithEmailAndPassword, signOut, onAuthStateChanged }
  from "https://www.gstatic.com/firebasejs/10.12.2/firebase-auth.js";

const firebaseConfig = {
  apiKey: "AIzaSyA9sKM76wSCqqYp2wnPPI1rs5RqU_mNgNY",
  authDomain: "voteiro-58491.firebaseapp.com",
  projectId: "voteiro-58491",
  storageBucket: "voteiro-58491.firebasestorage.app",
  messagingSenderId: "382284718688",
  appId: "1:382284718688:web:0f9b4a7f962bc7d8d2d905"
};
const app = initializeApp(firebaseConfig);
const db = initializeFirestore(app, { experimentalAutoDetectLongPolling: true }); // redes com proxy seguram a conexão em tempo real
const auth = getAuth(app);

const KEY = 'voteiro-eu';
const TEAM_EMAIL = 'gab.baccarat+equipe@gmail.com'; // login único da equipe; a senha é combinada no gabinete
const raw = { state: undefined, people: null, archive: undefined, live: null, returns: null, voided: null, log: [] };
let S = null;
const ui = { tab: 'pegar', me: null, last: null, flash: null, ret: null, q: '', filter: '', copied: null, busy: false, adm: false, user: null, error: null, authReady: false, admLogin: false };
try { ui.me = localStorage.getItem(KEY); } catch (e) {}

const $ = id => document.getElementById(id);
const esc = v => String(v).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const fmt = n => String(n).replace(/\B(?=(\d{3})+(?!\d))/g, '.');
const range = (a, b) => '<span class="num">' + fmt(a) + (a === b ? '' : ' a ' + fmt(b)) + '</span>';
const person = id => (S && S.people.find(p => p.id === id)) || { id, name: id, color: '#b0bec5' };
const pTag = id => { const p = person(id); return '<span class="person"><span class="dot" style="background:' + esc(p.color) + '"></span>' + esc(p.name) + '</span>'; };
const when = at => { if (!at) return 'sem data'; const d = new Date(at); return d.toLocaleDateString('pt-BR') + ' ' + d.toLocaleTimeString('pt-BR', { hour: '2-digit', minute: '2-digit' }); };
const greet = () => { const h = new Date().getHours(); return h < 12 ? 'Bom dia' : (h < 18 ? 'Boa tarde' : 'Boa noite'); };
const AVISO = '******************************************\n*ATENÇÃO*\nNão pegue número de voto nesta conversa. Utilize o voteiro online (link: https://gab144.github.io/voteiro/)\n******************************************';
const waMsg = (r, dev) => greet() + '! ' + (dev ? 'Devolvendo os votos ' : 'Pegando os votos ') + r.from + (r.from === r.to ? '' : ' a ' + r.to) + '.\n\n' + AVISO;
const qty = r => r.to - r.from + 1;
const iso = v => !v ? null : (v.toDate ? v.toDate().toISOString() : String(v));
const snapData = d => d.data({ serverTimestamps: 'estimate' });

function friendly(e) {
  const c = (e && e.code) || '';
  if (c.indexOf('permission-denied') >= 0) return 'O banco recusou a operação. Atualize a página e tente de novo; se continuar, avise a administração.';
  if (c.indexOf('unavailable') >= 0 || c.indexOf('network') >= 0) return 'Sem conexão com o banco de dados. Confira a internet e tente de novo.';
  if (c.indexOf('invalid-credential') >= 0 || c.indexOf('wrong-password') >= 0 || c.indexOf('user-not-found') >= 0 || c.indexOf('invalid-email') >= 0) return 'E-mail ou senha incorretos.';
  if (c.indexOf('too-many-requests') >= 0) return 'Muitas tentativas. Espere alguns minutos e tente de novo.';
  return (e && e.message) || 'Não foi possível concluir.';
}

/* ---------- dados ---------- */
function rebuild() {
  if (raw.state === undefined || raw.people === null || raw.archive === undefined || raw.live === null || raw.returns === null || raw.voided === null) return;
  if (raw.state === null) { S = null; render(); return; }
  const blocks = (raw.archive || []).map(r => ({ from: r[0], to: r[1], pid: r[2], at: r[3], via: 'grupo', live: false })).concat(raw.live);
  const d = Core.derive({ blocks, returns: raw.returns });
  S = { next: raw.state.next, block: raw.state.block, people: raw.people, blocks: d.blocks, free: d.free, voided: raw.voided, log: raw.log };
  if (ui.me && !S.people.some(p => p.id === ui.me && p.active)) ui.me = null;
  render();
}
function fail(e) { ui.error = friendly(e); render(); }
let unsubs = [];
function stopListening() { unsubs.forEach(u => u()); unsubs = []; Object.assign(raw, { state: undefined, people: null, archive: undefined, live: null, returns: null, voided: null, log: [] }); S = null; }
let lastSync = 0;
function relisten() { unsubs.forEach(u => u()); unsubs = []; listen(); }
function listen() {
  lastSync = Date.now();
  const onSnap = (...a) => unsubs.push(onSnapshot(...a));
  onSnap(doc(db, 'meta', 'state'), s => { raw.state = s.exists() ? s.data() : null; rebuild(); }, fail);
  onSnap(doc(db, 'archive', 'seed'), s => { raw.archive = s.exists() ? JSON.parse(s.data().json) : []; rebuild(); }, fail);
  onSnap(collection(db, 'people'), s => { raw.people = s.docs.map(d => Object.assign({ id: d.id }, d.data())).sort((a, b) => (a.order || 0) - (b.order || 0)); rebuild(); }, fail);
  onSnap(collection(db, 'blocks'), s => { raw.live = s.docs.map(d => { const x = snapData(d); return { from: x.from, to: x.to, pid: x.pid, at: iso(x.at), via: x.via, live: true }; }); rebuild(); }, fail);
  onSnap(collection(db, 'returns'), s => { raw.returns = s.docs.map(d => { const x = snapData(d); return { from: x.from, to: x.to, pid: x.pid, blockFrom: x.blockFrom, at: iso(x.at), takenBy: x.takenBy || null, takenAt: iso(x.takenAt) }; }); rebuild(); }, fail);
  onSnap(collection(db, 'voided'), s => { raw.voided = s.docs.map(d => d.data()); rebuild(); }, fail);
  onSnap(query(collection(db, 'log'), orderBy('at', 'desc'), limit(300)), s => { raw.log = s.docs.map(d => { const x = snapData(d); return { at: iso(x.at), type: x.type, pid: x.pid, from: x.from, to: x.to }; }); rebuild(); }, fail);
}
/* Mostra o resultado na hora, sem esperar o aviso do banco; a resposta do banco substitui estes dados em seguida. */
function localLog(type, pid, r) {
  const now = new Date().toISOString();
  if (!raw.log.some(e => e.type === type && e.pid === pid && e.from === r.from && e.to === r.to && Math.abs(new Date(e.at) - new Date(now)) < 60000)) raw.log.unshift({ at: now, type, pid, from: r.from, to: r.to });
}
function applyLocal(kind, pid, r, extra) {
  if (!raw.state || !raw.live || !raw.returns) return;
  const now = new Date().toISOString();
  if (kind === 'pegou') {
    if (!raw.live.some(b => b.from === r.from)) raw.live.push({ from: r.from, to: r.to, pid, at: now, via: 'novo', live: true });
    raw.state = Object.assign({}, raw.state, { next: Math.max(raw.state.next, r.to + 1) });
  } else if (kind === 'desfez') {
    raw.live = raw.live.filter(b => b.from !== r.from);
    raw.state = Object.assign({}, raw.state, { next: r.from });
  } else if (kind === 'devolveu') {
    const cur = raw.returns.find(x => x.from === r.from);
    if (cur) { cur.takenBy = null; cur.takenAt = null; }
    else raw.returns.push({ from: r.from, to: r.to, pid, blockFrom: extra, at: now, takenBy: null, takenAt: null });
  } else if (kind === 'pegou-devolvido') {
    const cur = raw.returns.find(x => x.from === r.from);
    if (cur) { cur.takenBy = pid; cur.takenAt = now; }
  }
  localLog(kind, pid, r);
  rebuild();
  setTimeout(relisten, 2500); // confere com o banco logo depois
}
const logRef = () => doc(collection(db, 'log'));
const logData = (type, pid, r) => ({ at: serverTimestamp(), type, pid, from: r.from, to: r.to });

async function opTake(pid) {
  return runTransaction(db, async tx => {
    const sref = doc(db, 'meta', 'state'), st = (await tx.get(sref)).data();
    const r = { from: st.next, to: st.next + st.block - 1 };
    tx.set(doc(db, 'blocks', String(r.from)), { from: r.from, to: r.to, pid, at: serverTimestamp(), via: 'novo' });
    tx.update(sref, { next: r.to + 1 });
    tx.set(logRef(), logData('pegou', pid, r));
    return r;
  });
}
async function opUndo() {
  return runTransaction(db, async tx => {
    const sref = doc(db, 'meta', 'state'), st = (await tx.get(sref)).data();
    const from = st.next - st.block, bref = doc(db, 'blocks', String(from)), b = await tx.get(bref);
    if (!b.exists() || b.data().via !== 'novo' || b.data().to !== st.next - 1) throw { message: 'A última faixa já foi alterada. Use a aba Devolver.' };
    if (S.blocks.some(x => x.blockFrom === from && !x.whole)) throw { message: 'Essa faixa já tem devolução registrada. Use a aba Devolver.' };
    const r = { from, to: b.data().to, pid: b.data().pid };
    tx.delete(bref); tx.update(sref, { next: from }); tx.set(logRef(), logData('desfez', r.pid, r));
    return r;
  });
}
async function opGiveBack(seg, a, b) {
  if (!Number.isInteger(a) || !Number.isInteger(b)) throw { message: 'Preencha os dois números da faixa.' };
  if (a > b) throw { message: 'O primeiro número precisa ser menor ou igual ao último.' };
  if (a < seg.from || b > seg.to) throw { message: 'Essa faixa não está inteira dentro do bloco escolhido. Confira os números.' };
  const batch = writeBatch(db), r = { from: a, to: b };
  if (seg.via === 'devolvido') {
    if (a !== seg.from || b !== seg.to) throw { message: 'Estes números vieram de uma devolução: só dá para devolver a faixa inteira (' + seg.from + ' a ' + seg.to + ').' };
    batch.update(doc(db, 'returns', String(seg.retFrom)), { takenBy: null, takenAt: null });
  } else {
    batch.set(doc(db, 'returns', String(a)), { from: a, to: b, pid: seg.pid, blockFrom: seg.blockFrom, at: serverTimestamp(), takenBy: null, takenAt: null });
  }
  batch.set(logRef(), logData('devolveu', seg.pid, r));
  await batch.commit();
  return r;
}
async function opTakeFree(pid, from) {
  return runTransaction(db, async tx => {
    const ref = doc(db, 'returns', String(from)), s = await tx.get(ref);
    if (!s.exists() || s.data().takenBy) throw { message: 'Esses números já foram pegos por outra pessoa.' };
    const r = { from: s.data().from, to: s.data().to };
    tx.update(ref, { takenBy: pid, takenAt: serverTimestamp() });
    tx.set(logRef(), logData('pegou-devolvido', pid, r));
    return r;
  });
}
async function opImport() {
  const seed = await (await fetch('seed.json', { cache: 'no-store' })).json();
  const ts = s => Timestamp.fromDate(new Date(s));
  const writes = [];
  seed.people.forEach((p, i) => writes.push([doc(db, 'people', p[0]), { name: p[1], color: p[2], active: p[3], order: i }]));
  seed.live.forEach(r => writes.push([doc(db, 'blocks', String(r[0])), { from: r[0], to: r[1], pid: r[2], at: ts(r[3]), via: 'grupo' }]));
  seed.voided.forEach(v => writes.push([doc(db, 'voided', String(v[0])), { from: v[0], to: v[1], note: v[2] }]));
  writes.push([doc(db, 'archive', 'seed'), { json: JSON.stringify(seed.archive) }]);
  for (let i = 0; i < writes.length; i += 50) {
    const batch = writeBatch(db);
    writes.slice(i, i + 50).forEach(w => batch.set(w[0], w[1]));
    await batch.commit();
  }
  await setDoc(doc(db, 'meta', 'state'), { next: seed.next, block: seed.block }); // por último: é o que "liga" o sistema
}

/* ---------- telas ---------- */
function note() { return ui.flash ? '<div class="' + (ui.flash.ok ? 'oknote' : 'err') + '">' + esc(ui.flash.text) + '</div>' : ''; }
function viewPegar() {
  const me = ui.me && person(ui.me), dis = (!me || ui.busy) ? 'disabled' : '';
  let h = '<div class="grid"><div class="stack"><section class="card"><h2>Pegar números</h2>';
  h += '<button class="btn primary" id="btnTake" ' + dis + '>' + (me ? 'Pegar ' + S.block + ' números para ' + esc(me.name) : 'Escolha seu nome acima') + '</button>';
  h += '<p class="hint">Faixa que será entregue: ' + range(S.next, S.next + S.block - 1) + '</p>';
  if (ui.last) {
    h += '<div class="result" role="status"><div>' + pTag(ui.last.pid) + ' pegou</div><div class="big num">' + fmt(ui.last.from) + ' a ' + fmt(ui.last.to) + '</div>'
      + '<div class="msg">' + esc(waMsg(ui.last, false)) + '</div><div class="row">'
      + '<button class="btn small" id="btnCopy">' + (ui.copied === 'wa' ? 'Copiado' : 'Copiar mensagem para o WhatsApp') + '</button>'
      + (ui.last.undo ? '<button class="btn small quiet" id="btnUndo" ' + (ui.busy ? 'disabled' : '') + '>Desfazer</button>' : '') + '</div>'
      + (ui.copied === 'falhou' ? '<div class="err">Não consegui copiar automaticamente. Selecione o texto acima e copie.</div>' : '') + '</div>';
  }
  h += note() + '</section><section class="card"><h2>Números devolvidos disponíveis</h2>';
  if (!S.free.length) h += '<p class="hint" style="margin:0">Nenhum número devolvido no momento.</p>';
  else {
    h += '<ul class="list">';
    S.free.forEach(f => {
      h += '<li><span>' + range(f.from, f.to) + ' <span class="when">· ' + qty(f) + ' núm. · devolvidos por ' + esc(person(f.pid).name) + '</span></span>'
        + '<button class="btn small" data-free="' + f.from + '" ' + dis + '>' + (me ? 'Pegar para ' + esc(me.name) : 'Escolha seu nome') + '</button></li>';
    });
    h += '</ul>';
  }
  h += '</section></div><section class="card"><h2>Últimas faixas</h2><ul class="list">';
  S.blocks.slice().sort((a, b) => b.from - a.from).slice(0, 10).forEach(b => {
    h += '<li><span>' + range(b.from, b.to) + '</span><span>' + pTag(b.pid) + '</span><span class="when">' + (b.via === 'devolvido' ? '<span class="pill dev">reaproveitado</span> ' : '') + esc(when(b.at)) + '</span></li>';
  });
  return h + '</ul></section></div>';
}
function mySegs() { return S.blocks.filter(b => b.pid === ui.me).sort((a, b) => b.from - a.from).slice(0, 8); }
function viewDevolver() {
  if (!ui.me) return '<section class="card"><h2>Devolver números</h2><p class="hint" style="margin:0">Escolha acima o nome de quem está devolvendo.</p></section>';
  const mine = mySegs();
  let h = '<section class="card"><h2>Devolver números de ' + esc(person(ui.me).name) + '</h2>';
  h += '<p class="hint" style="margin:0 0 10px">Escolha o bloco e informe a parte que não foi usada. Os números devolvidos ficam disponíveis para qualquer pessoa pegar.</p>';
  if (!mine.length) h += '<p class="hint">Nenhuma faixa registrada para este nome.</p>';
  h += '<ul class="list">';
  mine.forEach(b => {
    const open = ui.ret && ui.ret.from === b.from;
    h += '<li><span>' + range(b.from, b.to) + ' <span class="when">· ' + qty(b) + ' núm. · ' + esc(when(b.at)) + '</span></span>';
    if (b.via !== 'devolvido' && !b.live && !ui.adm) h += '<span class="when">Bloco anterior a set/2026: peça a devolução à administração.</span>';
    else if (b.via === 'devolvido') h += '<button class="btn small" data-reret="' + b.from + '" ' + (ui.busy ? 'disabled' : '') + '>Devolver a faixa inteira</button>';
    else if (!open) h += '<button class="btn small" data-ret="' + b.from + '" data-to="' + b.to + '">Devolver deste bloco</button>';
    else h += '<form class="row" id="retForm"><label for="retA">Do número<input type="number" id="retA" value="' + esc(ui.ret.a) + '" min="' + b.from + '" max="' + b.to + '"></label>'
      + '<label for="retB">Até o número<input type="number" id="retB" value="' + esc(ui.ret.b) + '" min="' + b.from + '" max="' + b.to + '"></label>'
      + '<button class="btn small" type="submit" ' + (ui.busy ? 'disabled' : '') + '>Confirmar devolução</button><button class="btn small quiet" type="button" id="retCancel">Cancelar</button></form>';
    h += '</li>';
  });
  h += '</ul>' + note();
  if (ui.flash && ui.flash.ok && ui.flash.range) h += '<div class="row" style="margin-top:8px"><span class="msg">' + esc(waMsg(ui.flash.range, true)) + '</span><button class="btn small" id="btnCopyDev">' + (ui.copied === 'dev' ? 'Copiado' : 'Copiar mensagem') + '</button></div>';
  return h + '</section>';
}
function viewConsultar() {
  let h = '<section class="card"><h2>De quem é este número?</h2><form class="row" id="qForm"><label for="q">Número do voto<input type="text" inputmode="numeric" id="q" value="' + esc(ui.q) + '" placeholder="57263" autocomplete="off"></label><button class="btn" type="submit" style="align-self:flex-end">Consultar</button></form>';
  if (ui.q !== '') {
    const r = Core.lookup(S, parseInt(String(ui.q).replace(/\D/g, ''), 10));
    h += '<div style="margin-top:14px">';
    if (r.status === 'pego') h += '<div class="row"><span class="pill ok">Pego</span> ' + pTag(r.block.pid) + '</div><p class="hint">Faixa ' + range(r.block.from, r.block.to) + ' · ' + esc(when(r.block.at)) + '</p>';
    else if (r.status === 'devolvido') h += '<div class="row"><span class="pill dev">Devolvido</span> disponível para pegar</div><p class="hint">Faixa ' + range(r.free.from, r.free.to) + ', devolvida por ' + esc(person(r.free.pid).name) + ' · ' + esc(when(r.free.at)) + '</p>';
    else if (r.status === 'inutilizado') h += '<div class="row"><span class="pill pla">Inutilizado</span></div><p class="hint">Faixa ' + range(r.voided.from, r.voided.to) + '. ' + esc(r.voided.note) + '</p>';
    else if (r.status === 'livre') h += '<div class="row"><span class="pill pla">Ainda não distribuído</span></div><p class="hint">A sequência está em ' + range(S.next, S.next) + '.</p>';
    else if (r.status === 'semregistro') h += '<div class="row"><span class="pill bad">Sem registro</span></div><p class="hint">Ninguém registrou este número, ou ele é anterior a 11/09/2023, quando o histórico começa (46.061).</p>';
    else h += '<div class="row"><span class="pill bad">Número inválido</span></div><p class="hint">Digite o número do voto, por exemplo 57263.</p>';
    h += '</div>';
  }
  return h + '</section>';
}
const TIPOS = { 'pegou': 'Pegou', 'devolveu': 'Devolveu', 'pegou-devolvido': 'Pegou devolvidos', 'desfez': 'Desfez', 'ajuste': 'Ajuste da sequência' };
function historyRows() {
  const rows = S.log.map(e => ({ at: e.at, type: TIPOS[e.type] || e.type, pid: e.pid, from: e.from, to: e.to }));
  const seen = {};
  S.blocks.forEach(b => { if (b.via === 'grupo' && !seen[b.blockFrom]) { seen[b.blockFrom] = 1; rows.push({ at: b.at, type: 'Pegou (WhatsApp)', pid: b.pid, from: b.from, to: b.to }); } });
  rows.sort((a, b) => (a.at && b.at) ? (a.at < b.at ? 1 : -1) : (a.at ? -1 : (b.at ? 1 : b.from - a.from)));
  return rows;
}
function viewHistorico() {
  const rows = historyRows().filter(r => !ui.filter || r.pid === ui.filter);
  let h = '<div class="stack">';
  h += '<section class="card"><div class="row" style="justify-content:space-between;margin-bottom:8px"><h2 style="margin:0">Histórico</h2><div class="row"><label for="filter" style="flex-direction:row;align-items:center;gap:8px">Pessoa<select id="filter"><option value="">Todas</option>';
  S.people.forEach(p => { h += '<option value="' + esc(p.id) + '"' + (ui.filter === p.id ? ' selected' : '') + '>' + esc(p.name) + (p.active ? '' : ' (saiu)') + '</option>'; });
  h += '</select></label><button class="btn small" id="btnCsv">Baixar para o Excel</button></div></div><div class="tablewrap"><table><thead><tr><th>Quando</th><th>Quem</th><th>O quê</th><th>Faixa</th><th>Qtd.</th></tr></thead><tbody>';
  if (!rows.length) h += '<tr><td colspan="5" class="when">Nada registrado para este filtro.</td></tr>';
  rows.slice(0, 300).forEach(r => { h += '<tr><td class="when">' + esc(when(r.at)) + '</td><td>' + pTag(r.pid) + '</td><td>' + esc(r.type) + '</td><td>' + range(r.from, r.to) + '</td><td class="num">' + qty(r) + '</td></tr>'; });
  if (rows.length > 300) h += '<tr><td colspan="5" class="when">Mostrando os 300 registros mais recentes de ' + rows.length + '. O arquivo do Excel traz todos.</td></tr>';
  return h + '</tbody></table></div></section></div>';
}
const EYE = '<svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M1 12s4-7 11-7 11 7 11 7-4 7-11 7S1 12 1 12z"/><circle cx="12" cy="12" r="3"/></svg>';
function pwField(id, label) {
  return '<label for="' + id + '">' + label + '<span class="pw"><input type="password" id="' + id + '" autocomplete="current-password"><button type="button" class="eye" data-eye="' + id + '" aria-pressed="false" aria-label="Mostrar a senha" title="Mostrar a senha">' + EYE + '</button></span></label>';
}
function viewTeamLogin() {
  if (ui.admLogin) return viewLogin('Entre com o login da administração.') + '<p class="hint"><button class="btn small quiet" id="toTeam">Voltar para a senha da equipe</button></p>';
  return '<section class="card" style="max-width:460px"><h2>Acesso da equipe</h2><p class="hint" style="margin:0 0 12px">Digite a senha do gabinete. Este aparelho fica liberado até alguém clicar em Sair.</p>'
    + '<form class="stack" id="teamForm" style="gap:10px">' + pwField('teamPass', 'Senha da equipe')
    + '<div><button class="btn" type="submit" ' + (ui.busy ? 'disabled' : '') + '>Entrar</button></div></form>' + note()
    + '<p class="hint"><button class="btn small quiet" id="toAdm">Sou da administração</button></p></section>';
}
function totalsCard() {
  const t = Core.totals(S); let max = 1; Object.keys(t).forEach(k => { max = Math.max(max, t[k]); });
  let h = '<section class="card"><h2>Números em poder de cada um</h2><div class="bars">';
  S.people.filter(p => t[p.id]).forEach(p => { h += '<div class="bar"><span>' + esc(p.name) + '</span><i style="width:' + Math.round(t[p.id] / max * 100) + '%;background:' + esc(p.color) + '"></i><span class="num">' + fmt(t[p.id]) + '</span></div>'; });
  return h + '</div><p class="hint">Visível só para a administração. Conta desde 11/09/2023.</p></section>';
}
function viewLogin(msg) {
  return '<section class="card" style="max-width:460px"><h2>Área restrita</h2><p class="hint" style="margin:0 0 12px">' + esc(msg || 'Só a administração altera a equipe e a sequência.') + '</p>'
    + '<form class="stack" id="admForm" style="gap:10px"><label for="admEmail">E-mail<input type="text" id="admEmail" style="font-family:var(--body);width:100%" autocomplete="username"></label>'
    + pwField('admPass', 'Senha')
    + '<div><button class="btn" type="submit" ' + (ui.busy ? 'disabled' : '') + '>Entrar</button></div></form>' + note() + '</section>';
}
function viewAdmin() {
  if (!ui.adm) return viewLogin('Só a administração altera a equipe e a sequência. Entre com o login da administração.') + '<p class="hint"><button class="btn small quiet" id="admOut">Sair deste aparelho</button></p>';
  let h = '<div class="row" style="justify-content:space-between;margin-bottom:10px"><span class="when">Administração: ' + esc(ui.user.email) + '</span><button class="btn small quiet" id="admOut">Sair da administração</button></div><div class="grid"><section class="card"><h2>Equipe</h2><ul class="list">';
  S.people.forEach(p => { h += '<li><span>' + pTag(p.id) + (p.active ? '' : ' <span class="pill pla">saiu</span>') + '</span><button class="btn small quiet" data-toggle="' + esc(p.id) + '" ' + (ui.busy ? 'disabled' : '') + '>' + (p.active ? 'Marcar como saiu' : 'Reativar') + '</button></li>'; });
  h += '</ul><form class="row" id="addForm" style="margin-top:12px"><label for="newName">Novo assistente<input type="text" id="newName" style="font-family:var(--body);width:200px" autocomplete="off"></label><button class="btn small" type="submit" style="align-self:flex-end">Incluir</button></form>'
    + '<p class="hint">Quem saiu continua no histórico, mas não aparece para pegar números.</p></section>';
  h += '<div class="stack"><section class="card"><h2>Sequência</h2><form class="row" id="nextForm"><label for="newNext">Próximo número livre<input type="number" id="newNext" value="' + S.next + '"></label><button class="btn small" type="submit" style="align-self:flex-end">Ajustar</button></form>'
    + '<p class="hint">Use só para corrigir o ponto de partida. Não é possível voltar para um número já entregue.</p>'
    + '<div class="row" style="margin-top:10px"><button class="btn small" id="admUndo" ' + (ui.busy ? 'disabled' : '') + '>Desfazer a última retirada</button></div>' + note() + '</section>';
  h += '<section class="card"><h2>Números inutilizados</h2><ul class="list">';
  S.voided.forEach(v => { h += '<li><span>' + range(v.from, v.to) + '</span><span class="when">' + esc(v.note) + '</span></li>'; });
  return h + '</ul></section></div></div><div style="margin-top:18px">' + totalsCard() + '</div>';
}
function viewSetup() {
  if (!ui.adm) return '<section class="card"><h2>Banco vazio</h2><p class="hint" style="margin:0 0 12px">O login ' + esc(ui.user.email) + ' não tem permissão de administração.</p><button class="btn small quiet" id="admOut">Sair</button></section>';
  return '<section class="card" style="max-width:560px"><h2>Carga inicial</h2><p class="hint" style="margin:0 0 12px">Carrega a equipe e o histórico do grupo (46.061 a 57.490). O próximo número livre será 57.491.</p><button class="btn" id="btnImport" ' + (ui.busy ? 'disabled' : '') + '>' + (ui.busy ? 'Carregando…' : 'Carregar o histórico inicial') + '</button>' + note() + '</section>';
}
function csv() {
  const out = ['Quando;Quem;O quê;De;Até;Quantidade'];
  historyRows().forEach(r => out.push([when(r.at), person(r.pid).name, r.type, r.from, r.to, qty(r)].join(';')));
  return '﻿' + out.join('\r\n');
}

/* ---------- desenho e eventos ---------- */
function render() {
  const st = $('status');
  if (ui.error) { st.hidden = false; st.textContent = ui.error + ' Se você está na rede do Tribunal, o acesso ao banco pode estar bloqueado.'; }
  else st.hidden = true;
  document.querySelectorAll('.tab').forEach(t => t.setAttribute('aria-selected', String(t.dataset.tab === ui.tab)));
  $('tabs').hidden = !ui.user; $('whoCard').hidden = !ui.user;
  if (!ui.authReady) return;
  if (!ui.user) { $('nextNum').textContent = '—'; $('view').innerHTML = viewTeamLogin(); return; }
  if (!S) {
    $('nextNum').textContent = '—'; $('who').innerHTML = '';
    if (raw.state === null) $('view').innerHTML = viewSetup();
    return;
  }
  $('nextNum').textContent = fmt(S.next);
  $('who').innerHTML = S.people.filter(p => p.active).map(p => '<button class="chip" data-me="' + esc(p.id) + '" aria-pressed="' + (ui.me === p.id) + '"><span class="dot" style="background:' + esc(p.color) + '"></span>' + esc(p.name) + '</button>').join('');
  $('view').innerHTML = { pegar: viewPegar, devolver: viewDevolver, consultar: viewConsultar, historico: viewHistorico, admin: viewAdmin }[ui.tab]();
}
function go(tab) { ui.tab = tab; ui.flash = null; ui.ret = null; ui.copied = null; render(); }
function copy(text, tag) {
  try { navigator.clipboard.writeText(text).then(() => { ui.copied = tag; render(); }, () => { ui.copied = 'falhou'; render(); }); }
  catch (e) { ui.copied = 'falhou'; render(); }
}
async function run(fn, done) {
  if (ui.busy) return;
  ui.busy = true; ui.flash = null; render();
  try { const r = await fn(); ui.busy = false; done && done(r); }
  catch (e) { ui.busy = false; ui.flash = { ok: false, text: friendly(e) }; }
  render();
}

document.addEventListener('click', ev => {
  const t = ev.target.closest('button'); if (!t) return;
  if (t.dataset.eye) {
    const inp = $(t.dataset.eye), show = inp.type === 'password';
    inp.type = show ? 'text' : 'password';
    t.setAttribute('aria-pressed', String(show));
    t.setAttribute('aria-label', show ? 'Ocultar a senha' : 'Mostrar a senha'); t.title = t.getAttribute('aria-label');
    return inp.focus();
  }
  if (t.dataset.tab) return go(t.dataset.tab);
  if (t.id === 'admOut') return void signOut(auth);
  if (t.id === 'toAdm' || t.id === 'toTeam') { ui.admLogin = t.id === 'toAdm'; ui.flash = null; return render(); }
  if (t.id === 'btnImport') return void run(opImport);
  if (!S) return;
  if (t.dataset.me) { ui.me = t.dataset.me; ui.flash = null; ui.ret = null; try { localStorage.setItem(KEY, ui.me); } catch (e) {} return render(); }
  if (t.id === 'btnTake') { const pid = ui.me; return void run(() => opTake(pid), r => { ui.last = { from: r.from, to: r.to, pid, undo: true }; ui.copied = null; applyLocal('pegou', pid, r); }); }
  if (t.dataset.free) { const pid = ui.me, from = +t.dataset.free; return void run(() => opTakeFree(pid, from), r => { ui.last = { from: r.from, to: r.to, pid, undo: false }; ui.copied = null; applyLocal('pegou-devolvido', pid, r); }); }
  if (t.id === 'btnCopy') return copy(waMsg(ui.last, false), 'wa');
  if (t.id === 'btnCopyDev') return copy(waMsg(ui.flash.range, true), 'dev');
  if (t.id === 'btnUndo' || (t.id === 'admUndo' && ui.adm)) return void run(opUndo, u => { ui.last = null; applyLocal('desfez', u.pid, u); ui.flash = { ok: true, text: 'Retirada de ' + person(u.pid).name + ' (' + u.from + ' a ' + u.to + ') desfeita. A sequência voltou para ' + fmt(u.from) + '.' }; });
  if (t.dataset.ret) { ui.ret = { from: +t.dataset.ret, a: t.dataset.ret, b: t.dataset.to }; ui.flash = null; return render(); }
  if (t.dataset.reret) { const seg = mySegs().find(b => b.from === +t.dataset.reret); return void run(() => opGiveBack(seg, seg.from, seg.to), r => { applyLocal('devolveu', seg.pid, r, seg.blockFrom); ui.flash = { ok: true, text: 'Devolvidos ' + qty(r) + ' números (' + r.from + ' a ' + r.to + ').', range: r }; }); }
  if (t.id === 'retCancel') { ui.ret = null; return render(); }
  if (t.dataset.toggle && ui.adm) { const p = person(t.dataset.toggle); return void run(() => updateDoc(doc(db, 'people', p.id), { active: !p.active })); }
  if (t.id === 'btnCsv') {
    const a = document.createElement('a'); a.href = URL.createObjectURL(new Blob([csv()], { type: 'text/csv;charset=utf-8' }));
    a.download = 'voteiro-historico.csv'; document.body.appendChild(a); a.click(); a.remove(); return;
  }
});
document.addEventListener('submit', ev => {
  ev.preventDefault();
  const id = ev.target.id;
  if (id === 'teamForm') { const pass = $('teamPass').value; return void run(() => signInWithEmailAndPassword(auth, TEAM_EMAIL, pass)); }
  if (id === 'admForm') {
    const email = $('admEmail').value.trim(), pass = $('admPass').value;
    ui.stayAdmin = !!ui.user; // login feito de dentro da aba Administração
    return void run(() => signInWithEmailAndPassword(auth, email, pass));
  }
  if (!S) return;
  if (id === 'retForm') {
    const seg = mySegs().find(b => b.from === ui.ret.from), a = parseInt($('retA').value, 10), b = parseInt($('retB').value, 10);
    ui.ret.a = $('retA').value; ui.ret.b = $('retB').value;
    run(() => opGiveBack(seg, a, b), r => { ui.ret = null; ui.copied = null; applyLocal('devolveu', seg.pid, r, seg.blockFrom); ui.flash = { ok: true, text: 'Devolvidos ' + qty(r) + ' números (' + r.from + (r.from === r.to ? '' : ' a ' + r.to) + ').', range: r }; });
  } else if (id === 'qForm') { ui.q = $('q').value.trim(); render(); const q = $('q'); if (q) q.focus(); }
  else if (id === 'addForm' && ui.adm) {
    const name = $('newName').value.trim(); if (!name) return;
    let pid = name.toLowerCase().normalize('NFD').replace(/[^a-z0-9]/g, '') || ('p' + Date.now());
    if (S.people.some(p => p.id === pid)) pid += Date.now();
    run(() => setDoc(doc(db, 'people', pid), { name, color: '#80cbc4', active: true, order: S.people.length }));
  } else if (id === 'nextForm' && ui.adm) {
    const n = parseInt($('newNext').value, 10); let top = Core.BASE;
    S.blocks.concat(S.free).forEach(x => { top = Math.max(top, x.to + 1); });
    if (!Number.isInteger(n) || n < top) { ui.flash = { ok: false, text: 'O menor valor possível é ' + fmt(top) + ', logo depois da última faixa entregue.' }; return render(); }
        run(async () => { const b = writeBatch(db); b.update(doc(db, 'meta', 'state'), { next: n }); b.set(logRef(), logData('ajuste', 'admin', { from: n, to: n })); await b.commit(); },
      () => { ui.flash = { ok: true, text: 'Sequência ajustada para ' + fmt(n) + '.' }; });
  }
});
document.addEventListener('change', ev => { if (ev.target.id === 'filter') { ui.filter = ev.target.value; render(); } });

onAuthStateChanged(auth, async user => {
  stopListening();
  ui.user = user; ui.adm = false; ui.authReady = true; ui.error = null; ui.flash = null; ui.admLogin = false; ui.last = null;
  ui.tab = (user && ui.stayAdmin) ? 'admin' : 'pegar'; ui.stayAdmin = false;
  render();
  if (!user) return;
  listen();
  if (user.email) { try { ui.adm = (await getDoc(doc(db, 'admins', user.email))).exists(); } catch (e) { ui.adm = false; } }
  render();
});

document.addEventListener('visibilitychange', () => { if (document.visibilityState === 'visible' && ui.user && Date.now() - lastSync > 60000) relisten(); });
window.addEventListener('online', () => { if (ui.user) relisten(); });
