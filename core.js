/* Regras do Voteiro: funções puras sobre o estado. Usadas pela página e pelos testes. */
var Core = (function () {
  var BASE = 37001; // primeiro número da planilha VOTEIRO

  function mergeFree(s) {
    s.free.sort(function (a, b) { return a.from - b.from; });
    var out = [];
    s.free.forEach(function (f) {
      var last = out[out.length - 1];
      if (last && last.to + 1 === f.from) last.to = f.to;
      else out.push(f);
    });
    s.free = out;
  }

  function take(s, pid, now) {
    var from = s.next, to = s.next + s.block - 1;
    s.blocks.push({ from: from, to: to, pid: pid, at: now, via: 'novo' });
    s.next = to + 1;
    s.log.push({ at: now, type: 'pegou', pid: pid, from: from, to: to });
    return { from: from, to: to };
  }

  function giveBack(s, pid, from, to, now) {
    if (!Number.isInteger(from) || !Number.isInteger(to)) return { error: 'Preencha os dois números da faixa.' };
    if (from > to) return { error: 'O primeiro número precisa ser menor ou igual ao último.' };
    var i = s.blocks.findIndex(function (b) { return b.pid === pid && b.from <= from && b.to >= to; });
    if (i < 0) return { error: 'Essa faixa não está inteira dentro de um bloco desta pessoa. Confira os números.' };
    var b = s.blocks[i], parts = [];
    if (b.from < from) parts.push(Object.assign({}, b, { to: from - 1 }));
    if (b.to > to) parts.push(Object.assign({}, b, { from: to + 1 }));
    Array.prototype.splice.apply(s.blocks, [i, 1].concat(parts));
    s.free.push({ from: from, to: to, pid: pid, at: now });
    mergeFree(s);
    s.log.push({ at: now, type: 'devolveu', pid: pid, from: from, to: to });
    return { from: from, to: to };
  }

  function takeFree(s, pid, from, now) {
    var i = s.free.findIndex(function (f) { return f.from === from; });
    if (i < 0) return { error: 'Esses números já foram pegos por outra pessoa.' };
    var f = s.free.splice(i, 1)[0];
    s.blocks.push({ from: f.from, to: f.to, pid: pid, at: now, via: 'devolvido' });
    s.log.push({ at: now, type: 'pegou-devolvido', pid: pid, from: f.from, to: f.to });
    return { from: f.from, to: f.to };
  }

  function undoLast(s, now) {
    var i = s.blocks.findIndex(function (b) {
      return b.via === 'novo' && b.to === s.next - 1 && b.from === s.next - s.block;
    });
    if (i < 0) return { error: 'A última faixa já foi alterada. Use a aba Devolver.' };
    var b = s.blocks.splice(i, 1)[0];
    s.next = b.from;
    s.log.push({ at: now, type: 'desfez', pid: b.pid, from: b.from, to: b.to });
    return { from: b.from, to: b.to, pid: b.pid };
  }

  function lookup(s, n) {
    if (!Number.isInteger(n) || n < BASE) return { status: 'fora' };
    var b = s.blocks.find(function (x) { return x.from <= n && x.to >= n; });
    if (b) return { status: 'pego', block: b };
    var f = s.free.find(function (x) { return x.from <= n && x.to >= n; });
    if (f) return { status: 'devolvido', free: f };
    var v = (s.voided || []).find(function (x) { return x.from <= n && x.to >= n; });
    if (v) return { status: 'inutilizado', voided: v };
    if (n >= s.next) return { status: 'livre' };
    return { status: 'semregistro' };
  }

  function totals(s) {
    var t = {};
    s.blocks.forEach(function (b) { t[b.pid] = (t[b.pid] || 0) + (b.to - b.from + 1); });
    return t;
  }


  /* Monta a posse atual: blocos (arquivo + vivos) menos devoluções; devoluções pegas viram faixa de quem pegou. */
  function derive(raw) {
    var rets = {}; // blockFrom -> devoluções
    (raw.returns || []).forEach(function (r) { (rets[r.blockFrom] = rets[r.blockFrom] || []).push(r); });
    var blocks = [], free = [];
    (raw.blocks || []).forEach(function (b) {
      var cuts = (rets[b.from] || []).slice().sort(function (x, y) { return x.from - y.from; });
      var cur = b.from;
      cuts.forEach(function (r) {
        if (r.from > cur) blocks.push({ from: cur, to: r.from - 1, pid: b.pid, at: b.at, via: b.via, blockFrom: b.from, live: !!b.live });
        if (r.takenBy) blocks.push({ from: r.from, to: r.to, pid: r.takenBy, at: r.takenAt, via: 'devolvido', blockFrom: b.from, live: !!b.live, retFrom: r.from });
        else free.push({ from: r.from, to: r.to, pid: r.pid, at: r.at });
        cur = Math.max(cur, r.to + 1);
      });
      if (cur <= b.to) blocks.push({ from: cur, to: b.to, pid: b.pid, at: b.at, via: b.via, blockFrom: b.from, live: !!b.live, whole: cuts.length === 0 });
    });
    free.sort(function (a, b) { return a.from - b.from; });
    return { blocks: blocks, free: free };
  }

  return { derive: derive, BASE: BASE, take: take, giveBack: giveBack, takeFree: takeFree, undoLast: undoLast, lookup: lookup, totals: totals };
})();
if (typeof module !== 'undefined') module.exports = Core;
