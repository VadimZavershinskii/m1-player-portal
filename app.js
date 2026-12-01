/* M1 Universe — player communicator and Warden terminal. Plain JS, no build step. */
(function () {
  'use strict';

  var BASE = document.body.getAttribute('data-base') || '/';
  var SCALES = [['system', 'Система'], ['planet', 'Планета'], ['location', 'Локация'], ['room', 'Помещение']];
  var LEVEL_NAME = { now: 'Видно сейчас', seen: 'Были сами', rep: 'Со слов NPC' };

  // ---------- tiny DOM helper (text only, never innerHTML with data) ----------
  function h(tag, attrs, kids) {
    var el = document.createElement(tag);
    attrs = attrs || {};
    Object.keys(attrs).forEach(function (k) {
      var v = attrs[k];
      if (v === null || v === undefined || v === false) return;
      if (k === 'class') el.className = v;
      else if (k === 'style') el.setAttribute('style', v);
      else if (k.slice(0, 2) === 'on') el.addEventListener(k.slice(2), v);
      else if (k === 'text') el.textContent = v;
      else el.setAttribute(k, v === true ? '' : v);
    });
    (kids || []).forEach(function (c) {
      if (c === null || c === undefined || c === false) return;
      el.appendChild(typeof c === 'string' ? document.createTextNode(c) : c);
    });
    return el;
  }
  function clear(el) { while (el.firstChild) el.removeChild(el.firstChild); }

  // ---------- live sync (optional): Firebase Realtime Database over plain REST + EventSource ----------
  // Config comes from data/live.json {db}; without it the portal works exactly as before.
  // A game is joined by its code: /m1/games/<CODE> = {campaign, name, created}; <room> below is that code.
  // Tree: /m1/<room>/<campaign>/state/seats/<pc>   = {player, device, t}   (who plays whom; t = heartbeat)
  //       /m1/<room>/<campaign>/state/newchars/<pc> = {name, class, sheet, look, bond, by, device}  (made in the portal)
  //       /m1/<room>/<campaign>/rolls/<pushId> = {who, pc, f, r, v, t}
  //       /m1/<room>/<campaign>/state/pos/<pc>      = {map, node, t}   (moved by the Warden during play)
  function fbKey(s) { return String(s || '').replace(/[.#$\[\]\/]/g, '_'); }
  //       /m1/<room>/<campaign>/table/<pushId> = {who, pc, role: player|warden, text, t}   (the shared scene chat)
  //       /m1/<room>/<campaign>/state/tablemark      = pushId of the last message handed to the Warden
  var Live = { cfg: null, room: null, cid: null, on: false, rolls: {}, pos: {}, table: {}, seats: {}, newchars: {}, tablemark: null, streams: [], listener: null };
  Live.base = function () { return Live.cfg.db.replace(/\/+$/, '') + '/m1/'; };
  Live.url = function (sub, query) {
    return Live.base() + encodeURIComponent(fbKey(Live.room)) + '/' +
      encodeURIComponent(fbKey(Live.cid)) + (sub ? '/' + sub : '') + '.json' + (query || '');
  };
  Live.notify = function () { if (Live.listener) Live.listener(); };
  function applyPath(tree, path, data) {
    var parts = String(path || '/').split('/').filter(Boolean);
    if (!parts.length) return data && typeof data === 'object' ? data : {};
    tree = tree && typeof tree === 'object' ? tree : {};
    var cur = tree;
    for (var i = 0; i < parts.length - 1; i++) { if (!cur[parts[i]] || typeof cur[parts[i]] !== 'object') cur[parts[i]] = {}; cur = cur[parts[i]]; }
    var last = parts[parts.length - 1];
    if (data === null) delete cur[last]; else cur[last] = data;
    return tree;
  }
  Live.disconnect = function () {
    Live.streams.forEach(function (es) { es.close(); });
    Live.streams = []; Live.cid = null; Live.rolls = {}; Live.pos = {}; Live.table = {}; Live.seats = {}; Live.newchars = {}; Live.tablemark = null; Live.state = {}; Live.stateLoaded = false; Live.on = false;
  };
  Live.connect = function (cid) {
    if (!Live.cfg || !Live.room || !window.EventSource) return;
    if (Live.cid === cid && Live.streams.length) return;
    Live.disconnect(); Live.cid = cid;
    function stream(sub, query, field) {
      var es = new EventSource(Live.url(sub, query));
      function onData(e, patch) {
        var msg; try { msg = JSON.parse(e.data); } catch (_) { return; }
        if (!msg) return;
        if (patch) Object.keys(msg.data || {}).forEach(function (k) { Live[field] = applyPath(Live[field], (msg.path === '/' ? '' : msg.path) + '/' + k, msg.data[k]); });
        else Live[field] = applyPath(Live[field], msg.path, msg.data);
        if (field === 'state') {   // one stream for the small shared state: seats, positions, new characters, hand-off mark
          Live.stateLoaded = true;
          var st = Live.state || {};
          Live.seats = st.seats || {}; Live.pos = st.pos || {}; Live.newchars = st.newchars || {}; Live.tablemark = st.tablemark || null;
        }
        Live.on = true; Live.lastError = null; Live.notify();
      }
      es.addEventListener('put', function (e) { onData(e, false); });
      es.addEventListener('patch', function (e) { onData(e, true); });
      es.addEventListener('cancel', function () { Live.on = false; Live.notify(); });
      es.onerror = function () { if (Live.on) { Live.on = false; Live.notify(); } };
      Live.streams.push(es);
    }
    // Three streams only: browsers on HTTP/1.1 allow ~6 connections per host and writes need one free.
    stream('rolls', '?orderBy=%22$key%22&limitToLast=40', 'rolls');
    stream('table', '?orderBy=%22$key%22&limitToLast=150', 'table');
    stream('state', '', 'state');
  };
  // Games: a short code -> which campaign it plays.
  var CODE_ABC = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  function normCode(s) { return String(s || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 12); }
  function showCode(s) { s = normCode(s); return s.length === 6 ? s.slice(0, 3) + '-' + s.slice(3) : s; }
  Live.findGame = function (code) {
    return fetch(Live.base() + 'games/' + encodeURIComponent(normCode(code)) + '.json').then(function (r) {
      if (!r.ok) throw new Error('нет связи с сервером (' + r.status + ')'); return r.json();
    });
  };
  Live.createGame = function (campaign, name) {
    var code = ''; for (var i = 0; i < 6; i++) code += CODE_ABC[Math.floor(Math.random() * CODE_ABC.length)];
    return fetch(Live.base() + 'games/' + code + '.json', { method: 'PUT',
      body: JSON.stringify({ campaign: campaign, name: name, created: { '.sv': 'timestamp' } }) })
      .then(function (r) { if (!r.ok) throw new Error('не удалось создать игру (' + r.status + ')'); return code; });
  };
  Live.sit = function (pc, seat) { seat.t = { '.sv': 'timestamp' }; return Live.send('PUT', 'state/seats/' + encodeURIComponent(fbKey(pc)), seat, true); };
  Live.beat = function (pc) { return Live.send('PUT', 'state/seats/' + encodeURIComponent(fbKey(pc)) + '/t', { '.sv': 'timestamp' }); };
  Live.stand = function (pc) { return Live.send('DELETE', 'state/seats/' + encodeURIComponent(fbKey(pc))); };
  Live.seat = function (pc) { return Live.seats && Live.seats[fbKey(pc)]; };
  function online(seat) { return seat && typeof seat.t === 'number' && Date.now() - seat.t < 80000; }
  function ago(t) {
    if (typeof t !== 'number') return '';
    var m = Math.round((Date.now() - t) / 60000);
    return m < 1 ? 'только что' : m < 60 ? m + ' мин назад' : Math.round(m / 60) + ' ч назад';
  }
  function deviceId() {
    var d = store('m1.device');
    if (!d) { d = Math.random().toString(36).slice(2) + Date.now().toString(36); store('m1.device', d); }
    return d;
  }
  // strict: the caller needs to know the write failed (saving a character, taking a seat).
  Live.send = function (method, sub, body, strict) {
    if (!Live.cfg || !Live.cid) return strict ? Promise.reject(new Error('нет подключения к игре')) : Promise.resolve();
    return fetch(Live.url(sub), { method: method, body: body === undefined ? undefined : JSON.stringify(body) })
      .then(function (r) { if (!r.ok) { var e = new Error(String(r.status)); e.status = r.status; throw e; } })
      .catch(function (e) {
        Live.on = false; Live.lastError = explainError(e); Live.notify();
        if (strict) throw new Error(Live.lastError);
      });
  };
  function explainError(e) {
    var st = e && e.status;
    if (st === 401 || st === 403) return 'база отклонила запись (' + st + '): правила Firebase не совпадают с версией портала — обновите их по «portal/Live Sync.md»';
    if (st) return 'ошибка базы ' + st;
    return 'нет связи с базой — проверьте интернет';
  }
  Live.roll = function (entry) { entry.t = { '.sv': 'timestamp' }; return Live.send('POST', 'rolls', entry); };
  Live.move = function (pc, map, node) { return Live.send('PUT', 'state/pos/' + encodeURIComponent(fbKey(pc)), { map: map, node: node, t: { '.sv': 'timestamp' } }); };
  Live.resetPositions = function () { return Live.send('DELETE', 'state/pos'); };
  Live.say = function (entry) { entry.t = { '.sv': 'timestamp' }; return Live.send('POST', 'table', entry); };
  Live.markHanded = function (key) { return Live.send('PUT', 'state/tablemark', key); };
  Live.livePos = function (pcId) { return Live.pos && Live.pos[fbKey(pcId)]; };

  // On which node of `mapId` is someone standing at (pMap, pNode)? Walks up the parent chain.
  function nodeOnMap(maps, mapId, pMap, pNode) {
    var cur = pMap, node = pNode, guard = 0;
    while (cur && guard++ < 8) {
      if (cur === mapId) return node;
      var mm = maps[cur]; if (!mm) return null;
      node = mm.parentNode; cur = mm.parent;
    }
    return null;
  }

  // ---------- map viewer (player and Warden) ----------
  function MapViewer(campaign, mode, onChange) {
    this.c = campaign;
    this.mode = mode;
    this.onChange = onChange || function () {};
    var mine = myEntry(campaign);
    this.mapId = (mine && campaign.maps[mine.map] && mine.map) || (campaign.maps[campaign.startMap] && campaign.startMap) || Object.keys(campaign.maps)[0] || null;
    this.sel = null;
    this.zoom = window.innerWidth < 600 ? 0.7 : 1;
    this.pan = { x: 0, y: 0 };
    this.root = h('div', { class: 'mapwrap' });
    this.side = h('div', { class: 'side' });
    this.render();
  }
  MapViewer.prototype.map = function () { return this.c.maps[this.mapId]; };
  function myEntry(c) {
    var party = c.party || [];
    return party.filter(function (p) { return c.meId && p.id === c.meId; })[0] || party[0] || null;
  }
  function title(m) {
    if (!m.levelName || m.name.toLowerCase().indexOf(String(m.levelName).toLowerCase()) >= 0) return m.name;
    return m.name + ' — ' + m.levelName;
  }
  MapViewer.prototype.open = function (id, nodeId) {
    if (!this.c.maps[id]) return;
    this.mapId = id;
    this.sel = nodeId || null;
    this.render();
    this.center();
  };
  MapViewer.prototype.chain = function () {
    var out = [], id = this.mapId, guard = 0;
    while (id && this.c.maps[id] && guard++ < 8) { out.unshift(this.c.maps[id]); id = this.c.maps[id].parent; }
    return out;
  };
  MapViewer.prototype.mapForScale = function (scale) {
    var chain = this.chain();
    for (var i = 0; i < chain.length; i++) if (chain[i].scale === scale) return chain[i].id;
    var ids = Object.keys(this.c.maps);
    var withMe = ids.filter(function (k) { return this.c.maps[k].scale === scale && this.c.maps[k].focus; }, this);
    if (withMe.length) return withMe[0];
    var any = ids.filter(function (k) { return this.c.maps[k].scale === scale; }, this);
    return any[0] || null;
  };
  MapViewer.prototype.center = function () {
    var m = this.map(); if (!m) return;
    var vp = this.viewport; if (!vp) return;
    var W = vp.clientWidth, H = vp.clientHeight, cx = m.canvas.width / 2, cy = m.canvas.height / 2;
    if (m.scale === 'system') {   // whole system in view; positions are not marked on this scale
      this.zoom = Math.max(0.55, Math.min(1, Math.min(W / m.canvas.width, H / m.canvas.height) * 0.98));
      this.pan = { x: W / 2 - cx * this.zoom, y: H / 2 - cy * this.zoom };
      this.applyTransform();
      return;
    }
    var focus = m.focus && m.nodes.filter(function (n) { return n.id === m.focus; })[0];
    if (focus) { cx = focus.rect[0] + focus.rect[2] / 2; cy = focus.rect[1] + focus.rect[3] / 2; }
    if (!focus && W < 600) this.zoom = Math.min(this.zoom, W / m.canvas.width);
    this.pan = { x: W / 2 - cx * this.zoom, y: H / 2 - cy * this.zoom };
    this.applyTransform();
  };
  MapViewer.prototype.centerOnMe = function () {
    var self = this, mine = myEntry(this.c);
    if (mine && mine.map && mine.map !== this.mapId) { this.open(mine.map, mine.node); return; }
    self.center();
  };
  MapViewer.prototype.applyTransform = function () {
    if (this.world) this.world.style.transform = 'translate(' + this.pan.x + 'px,' + this.pan.y + 'px) scale(' + this.zoom + ')';
  };
  MapViewer.prototype.zoomBy = function (f) {
    var vp = this.viewport, W = vp.clientWidth / 2, H = vp.clientHeight / 2, z = this.zoom;
    var nz = Math.max(0.25, Math.min(2.5, z * f));
    this.pan = { x: W - (W - this.pan.x) * nz / z, y: H - (H - this.pan.y) * nz / z };
    this.zoom = nz;
    this.applyTransform();
  };

  MapViewer.prototype.render = function () {
    var self = this, root = this.root, m = this.map();
    clear(root);
    if (!m) {
      root.appendChild(h('div', { class: 'viewport' }, [h('div', { class: 'empty', text: 'КАРТА ПУСТА · ЕЩЁ НИЧЕГО НЕ ИЗВЕСТНО' })]));
      this.renderSide();
      return;
    }
    var chain = this.chain();
    root.appendChild(h('div', { class: 'crumbs', text: chain.map(title).join('  ›  ') }));
    root.appendChild(h('div', { class: 'mapname', text: title(m) }));

    var scaleChips = h('div', { class: 'chips', role: 'group', 'aria-label': 'Масштаб карты' });
    SCALES.forEach(function (s) {
      var target = self.mapForScale(s[0]);
      scaleChips.appendChild(h('button', { type: 'button', class: 'chip', 'aria-pressed': m.scale === s[0] ? 'true' : 'false',
        disabled: target ? null : true, text: s[1], onclick: function () { if (target) self.open(target); } }));
    });
    root.appendChild(scaleChips);

    if (m.scale === 'location' && m.station) {
      var levels = Object.keys(this.c.maps).map(function (k) { return self.c.maps[k]; })
        .filter(function (x) { return x.scale === 'location' && x.station === m.station; })
        .sort(function (a, b) { return (b.level || 0) - (a.level || 0); });
      if (levels.length > 1) {
        var lc = h('div', { class: 'chips', role: 'group', 'aria-label': 'Уровень' });
        levels.forEach(function (x) {
          lc.appendChild(h('button', { type: 'button', class: 'chip', 'aria-pressed': x.id === m.id ? 'true' : 'false',
            text: x.levelName || x.name, onclick: function () { self.open(x.id); } }));
        });
        root.appendChild(lc);
      }
    }

    var world = h('div', { class: 'world', style: 'width:' + m.canvas.width + 'px;height:' + m.canvas.height + 'px' });
    var byId = {};
    m.nodes.forEach(function (n) { byId[n.id] = n; });

    (m.links || []).forEach(function (L) {
      var na = byId[L.from], nb = byId[L.to];
      if (na && nb && na.shape === 'dot' && nb.shape === 'dot') {
        // system scale: dashed route between dot centres, travel time on the line
        var ax = na.at[0], ay = na.at[1], bx = nb.at[0], by = nb.at[1];
        var d = Math.hypot(bx - ax, by - ay) || 1, ux = (bx - ax) / d, uy = (by - ay) / d;
        var x1 = ax + ux * (na.r + 4), y1 = ay + uy * (na.r + 4), x2 = bx - ux * (nb.r + 4), y2 = by - uy * (nb.r + 4);
        var len = Math.hypot(x2 - x1, y2 - y1), ang = Math.atan2(y2 - y1, x2 - x1) * 180 / Math.PI;
        world.appendChild(h('div', { class: 'route' + (L.kind === 'rumor' ? ' rumor' : ''),
          style: 'left:' + x1 + 'px;top:' + y1 + 'px;width:' + len + 'px;transform:rotate(' + ang + 'deg)' }));
        if (L.label) {
          var nx = -uy, ny = ux; if (ny > 0) { nx = -nx; ny = -ny; }
          world.appendChild(h('div', { class: 'route-label', text: L.label,
            style: 'left:' + ((x1 + x2) / 2 + nx * 10) + 'px;top:' + ((y1 + y2) / 2 + ny * 10) + 'px' }));
        }
        return;
      }
      var a = na && na.rect, b = nb && nb.rect;
      if (!a || !b) return;
      var style = (L.kind === 'hull' || L.kind === 'orbit' || L.kind === 'unknown') ? 'dashed' : (L.kind === 'rumor' ? 'dotted' : 'solid');
      var lo = Math.max(a[0], b[0]), hi = Math.min(a[0] + a[2], b[0] + b[2]), lx, ly;
      if (lo < hi) {
        var x = (lo + hi) / 2, y1 = a[1] < b[1] ? a[1] + a[3] : b[1] + b[3], y2 = a[1] < b[1] ? b[1] : a[1];
        world.appendChild(h('div', { class: 'link', style: 'left:' + (x - 1) + 'px;top:' + y1 + 'px;height:' + (y2 - y1) + 'px;border-left:2px ' + style + ' #FFB000' }));
        lx = x + 10; ly = (y1 + y2) / 2 - 8;
      } else {
        var lo2 = Math.max(a[1], b[1]), hi2 = Math.min(a[1] + a[3], b[1] + b[3]);
        var y = lo2 < hi2 ? (lo2 + hi2) / 2 : (a[1] + a[3] / 2 + b[1] + b[3] / 2) / 2;
        var x1 = a[0] < b[0] ? a[0] + a[2] : b[0] + b[2], x2 = a[0] < b[0] ? b[0] : a[0];
        world.appendChild(h('div', { class: 'link', style: 'top:' + (y - 1) + 'px;left:' + x1 + 'px;width:' + (x2 - x1) + 'px;border-top:2px ' + style + ' #FFB000' }));
        lx = x1 + 4; ly = y - 22;
      }
      if (L.label) world.appendChild(h('div', { class: 'link-label', style: 'left:' + lx + 'px;top:' + ly + 'px', text: L.label }));
    });

    var ordered = m.nodes.slice().sort(function (a, b) { return (a.parent ? 1 : 0) - (b.parent ? 1 : 0); });
    ordered.forEach(function (n) {
      if (n.shape === 'dot') {
        var pc = 'dotnode b-' + (n.body || 'station') + (n.level === 'rep' && self.mode !== 'warden' ? ' rep' : '') + (self.sel === n.id ? ' sel' : '');
        var tag = n.tag || 'right';
        var lab = h('span', { class: 'dl t-' + tag, style: '--r:' + n.r + 'px' }, [
          h('span', { text: n.name + (n.zoom ? ' ⊕' : '') }),
          h('span', { class: 'sub', text: n.level === 'rep' && self.mode !== 'warden' ? 'со слов' : (n.sub || '') }),
          self.mode === 'warden' && n.secret ? h('span', { class: 'flag', text: 'СЕКРЕТ' }) : null
        ]);
        world.appendChild(h('button', { type: 'button', class: pc, 'aria-pressed': self.sel === n.id ? 'true' : 'false', 'aria-label': n.name,
          style: 'left:' + n.at[0] + 'px;top:' + n.at[1] + 'px',
          onclick: function () { if (self.moved) return; self.sel = n.id; self.render(); } },
          [h('span', { class: 'pt', style: 'width:' + (2 * n.r) + 'px;height:' + (2 * n.r) + 'px' }), lab]));
        return;
      }
      var r = n.rect, small = r[3] < 90;
      var cls = 'node' + (n.shape === 'circle' ? ' circle' : '') + (n.level ? ' lv-' + n.level : '') + (n.closed ? ' closed' : '') + (self.sel === n.id ? ' sel' : '');
      if (self.mode === 'warden') cls = cls.replace(/ lv-(now|rep)/, '');
      var kids = [h('span', { text: n.name }), h('span', { class: 'sub', text: n.sub })];
      if (!small && n.shape !== 'circle') (n.pins || []).slice(0, 2).forEach(function (p) { kids.push(h('span', { class: 'pin', text: p })); });
      if (self.mode === 'warden' && n.secret) kids.push(h('span', { class: 'flag', text: 'СЕКРЕТ' }));
      if (n.zoom) kids.push(h('span', { class: 'badge', 'aria-hidden': 'true', text: '⊕' }));
      if (n.exit) kids.push(h('span', { class: 'exit', text: '⇅ ' + n.exit.label }));
      world.appendChild(h('button', { type: 'button', class: cls, 'aria-pressed': self.sel === n.id ? 'true' : 'false',
        style: 'left:' + r[0] + 'px;top:' + r[1] + 'px;width:' + r[2] + 'px;height:' + r[3] + 'px',
        onclick: function () { if (self.moved) return; self.sel = n.id; self.render(); } }, kids));
    });

    var markers = m.markers || [];
    if (this.c.live && m.scale !== 'system') {   // live positions replace the exported player markers
      var grouped = {};
      (this.c.party || []).forEach(function (p) {
        var nid = nodeOnMap(self.c.maps, m.id, p.map, p.node);
        if (nid && byId[nid]) (grouped[nid] = grouped[nid] || []).push(p.character);
      });
      markers = markers.filter(function (mk) { return mk.kind !== 'pc'; });
      Object.keys(grouped).forEach(function (nid) { markers.unshift({ node: nid, kind: 'pc', label: grouped[nid].join(', ') }); });
    }
    var slots = {};
    markers.forEach(function (mk) {
      var n = byId[mk.node]; if (!n) return;
      var r = n.rect, i = slots[mk.node] || 0; slots[mk.node] = i + 1;
      var icon = mk.kind === 'pc' ? h('span', { class: 'dot' }) : h('span', { class: 'ring' + (mk.kind === 'npc-rep' ? ' dotted' : '') + (mk.kind === 'npc-now' ? ' now' : '') });
      world.appendChild(h('div', { class: 'mk ' + mk.kind, style: 'left:' + (r[0] + 14) + 'px;top:' + (r[1] + r[3] - 26 - i * 20) + 'px' }, [icon, h('span', { text: mk.label })]));
    });

    var vp = h('section', { class: 'viewport', 'aria-label': 'Карта. Перетаскивайте, чтобы прокрутить.' }, [world]);
    var ctrls = h('div', { class: 'ctrls' }, [
      m.parent && this.c.maps[m.parent] ? h('button', { type: 'button', class: 'btn', 'aria-label': 'Масштаб выше', text: '↑', onclick: function () { self.open(m.parent, m.parentNode); } }) : null,
      h('button', { type: 'button', class: 'btn', 'aria-label': 'Уменьшить', text: '−', onclick: function () { self.zoomBy(1 / 1.25); } }),
      h('button', { type: 'button', class: 'btn', 'aria-label': 'Увеличить', text: '+', onclick: function () { self.zoomBy(1.25); } }),
      h('button', { type: 'button', class: 'btn', 'aria-label': 'Центр на мне', text: '◎', onclick: function () { self.centerOnMe(); } })
    ]);
    vp.appendChild(ctrls);
    this.viewport = vp; this.world = world;
    this.bindDrag(vp);
    root.appendChild(vp);
    this.applyTransform();
    this.renderSide();
    var first = !this.rendered; this.rendered = true;
    if (first) requestAnimationFrame(function () { self.center(); });
  };

  MapViewer.prototype.bindDrag = function (vp) {
    var self = this, pointers = {}, start = null, pinch = null;
    vp.addEventListener('pointerdown', function (e) {
      pointers[e.pointerId] = { x: e.clientX, y: e.clientY };
      var ids = Object.keys(pointers);
      if (ids.length === 1) { start = { x: e.clientX, y: e.clientY, px: self.pan.x, py: self.pan.y }; self.moved = false; }
      if (ids.length === 2) {
        var a = pointers[ids[0]], b = pointers[ids[1]];
        pinch = { d: Math.hypot(a.x - b.x, a.y - b.y), z: self.zoom };
      }
    });
    vp.addEventListener('pointermove', function (e) {
      if (!pointers[e.pointerId]) return;
      pointers[e.pointerId] = { x: e.clientX, y: e.clientY };
      var ids = Object.keys(pointers);
      if (ids.length === 2 && pinch) {
        var a = pointers[ids[0]], b = pointers[ids[1]];
        var f = Math.hypot(a.x - b.x, a.y - b.y) / pinch.d;
        self.zoomBy((pinch.z * f) / self.zoom);
        self.moved = true;
        return;
      }
      if (!start) return;
      var dx = e.clientX - start.x, dy = e.clientY - start.y;
      if (!self.moved && Math.abs(dx) + Math.abs(dy) > 6) { self.moved = true; vp.classList.add('dragging'); try { vp.setPointerCapture(e.pointerId); } catch (_) {} }
      if (self.moved) { self.pan = { x: start.px + dx, y: start.py + dy }; self.applyTransform(); }
    });
    function end(e) {
      delete pointers[e.pointerId];
      if (Object.keys(pointers).length < 2) pinch = null;
      if (!Object.keys(pointers).length) { start = null; vp.classList.remove('dragging'); setTimeout(function () { self.moved = false; }, 0); }
    }
    vp.addEventListener('pointerup', end);
    vp.addEventListener('pointercancel', end);
    vp.addEventListener('wheel', function (e) { e.preventDefault(); self.zoomBy(e.deltaY < 0 ? 1.1 : 1 / 1.1); }, { passive: false });
  };

  MapViewer.prototype.renderSide = function () {
    var self = this, side = this.side, m = this.map();
    clear(side);
    var n = m && (m.nodes.filter(function (x) { return x.id === self.sel; })[0] || m.nodes.filter(function (x) { return x.id === m.focus; })[0]);
    if (n) {
      var card = h('div', { class: 'card' }, [
        h('div', { class: 'tag', text: self.mode === 'warden' ? 'Игрок: ' + ({ now: 'видит сейчас', seen: 'был', rep: 'со слов' }[n.level] || 'не знает') : (LEVEL_NAME[n.level] || '') }),
        h('h2', { text: n.name }),
        h('p', { text: n.text || '' })
      ]);
      (n.pins || []).forEach(function (p) { card.appendChild(h('div', { class: 'pinrow', text: p })); });
      if (self.mode === 'warden') {
        if (n.secret) card.appendChild(h('div', { class: 'secret', text: 'СЕКРЕТ: ' + n.secret }));
        (n.events || []).forEach(function (ev) { card.appendChild(h('div', { class: 'secret', text: '◆ ' + ev })); });
      }
      if (n.zoom) card.appendChild(h('button', { type: 'button', class: 'act', text: '⊕ ОТКРЫТЬ ПОДРОБНЕЕ', onclick: function () { self.open(n.zoom); } }));
      if (n.exit) card.appendChild(h('button', { type: 'button', class: 'act', text: '⇅ ПЕРЕЙТИ: ' + n.exit.label, onclick: function () { self.open(n.exit.map); } }));
      if (self.mode !== 'warden' && Live.room && m.scale !== 'system' && self.c.meId &&
          (self.c.party || []).some(function (p) { return p.id === self.c.meId; })) {
        card.appendChild(h('button', { type: 'button', class: 'act', text: '◉ Я ЗДЕСЬ (ВИДНО ОТРЯДУ)',
          onclick: function () { Live.move(self.c.meId, m.id, n.id); } }));
      }
      if (self.mode === 'warden' && Live.room && m.scale !== 'system') {
        (self.c.party || []).forEach(function (p) {
          card.appendChild(h('button', { type: 'button', class: 'act', text: '◉ ' + p.character + ' → СЮДА (ВСЕМ)',
            onclick: function () { Live.move(p.id, m.id, n.id); } }));
        });
      }
      side.appendChild(card);
    }
    var party = h('div', { class: 'card' }, [h('div', { class: 'tag', text: 'Персонажи игроков' })]);
    (this.c.party || []).forEach(function (p) {
      var pm = self.c.maps[p.map];
      var where = pm ? title(pm) : '—';
      var node = pm && pm.nodes.filter(function (x) { return x.id === p.node; })[0];
      var me = self.c.meId && p.id === self.c.meId;
      party.appendChild(h('div', { class: 'row' + (me ? ' me' : '') }, [h('span', { text: (me ? '◉ ' : '● ') + p.character + (me ? ' · вы' : '') }),
        h('span', { class: 'tag', text: (node ? node.name : (pm ? where : 'вне вашей карты')) + (p.live ? ' · live' : '') })]));
    });
    if (self.mode === 'warden' && Live.room && self.c.live) {
      party.appendChild(h('button', { type: 'button', class: 'act', text: '↺ СБРОСИТЬ ЖИВЫЕ ПОЗИЦИИ', onclick: function () { Live.resetPositions(); } }));
    }
    if (!(this.c.party || []).length) party.appendChild(h('p', { text: 'Позиции появятся после первой сессии.' }));
    side.appendChild(party);
    side.appendChild(h('div', { class: 'legend' }, [
      h('span', {}, [h('i', { class: 'sw', style: 'background:#2A1D00;border-width:3px' }), 'видно сейчас']),
      h('span', {}, [h('i', { class: 'sw' }), 'были сами']),
      h('span', {}, [h('i', { class: 'sw', style: 'border-style:dotted' }), 'со слов NPC']),
      h('span', {}, [h('i', { class: 'dot' }), 'игроки', h('i', { class: 'ring' }), 'NPC: видели', h('i', { class: 'ring dotted' }), 'со слов']),
      h('span', { text: '◆ событие · ✎ заметка · ? слух · ↺ кто был · ⊕ подробнее' })
    ]));
    this.onChange();
  };

  // ---------- character, dice, gear ----------
  function characterPane(c) {
    var ch = c.character || {}, s = ch.sheet;
    var pane = h('div', { class: 'pane' });
    pane.appendChild(h('div', { class: 'card' }, [h('h2', { text: ch.name || '—' }), h('div', { class: 'tag', text: ch['class'] || '' }),
      ch.look ? h('p', { text: ch.look }) : null, ch.bond ? h('p', { class: 'tag', text: 'Связь: ' + ch.bond }) : null].filter(Boolean)));
    if (ch.fresh) {
      var done = h('p', { class: 'tag', role: 'status' });
      pane.appendChild(h('div', { class: 'card hostbox' }, [h('div', { class: 'tag', text: 'Создан в портале · ещё не записан в вики' }),
        h('p', { text: 'После сессии ведущий записывает лист в репозиторий. Заметку можно скопировать и вставить в чат ведущего.' }),
        h('button', { type: 'button', class: 'act', text: '⧉ СКОПИРОВАТЬ ЗАМЕТКУ ДЛЯ ВИКИ', onclick: function () {
          copyText(wikiNote(ch)).then(function () { done.textContent = 'Скопировано.'; });
        } }), done]));
    }
    if (!s) { pane.appendChild(h('div', { class: 'card' }, [h('p', { text: 'Лист персонажа ещё не опубликован ведущим.' })])); return pane; }
    var hp = s.health || {}, w = s.wounds || {};
    var pips = h('span', { class: 'pips' });
    for (var i = 0; i < (w.max || 0); i++) pips.appendChild(h('i', { class: 'ring' + (i < (w.current || 0) ? ' on' : '') }));
    pips.appendChild(h('span', { text: (w.current || 0) + ' / ' + (w.max || 0) }));
    pane.appendChild(h('div', { class: 'card' }, [
      h('div', { class: 'row' }, [h('span', { class: 'tag', text: 'Здоровье' }), h('b', { style: 'font-size:20px', text: (hp.current || 0) + ' / ' + (hp.max || 0) })]),
      h('div', { class: 'bar', 'aria-hidden': 'true' }, [h('i', { style: 'width:' + (hp.max ? Math.max(0, Math.min(100, 100 * hp.current / hp.max)) : 0) + '%' })]),
      h('div', { class: 'row' }, [h('span', { class: 'tag', text: 'Раны' }), pips]),
      h('div', { class: 'row' }, [h('span', { class: 'tag', text: 'Стресс' }), h('b', { style: 'font-size:20px', text: String(s.stress || 0) })])
    ]));
    var cond = h('div', { class: 'card' }, [h('div', { class: 'tag', text: 'Повреждения и состояния' })]);
    if ((s.conditions || []).length) s.conditions.forEach(function (x) { cond.appendChild(h('div', { class: 'row' }, [h('span', { text: x.name }), h('span', { class: 'tag', text: x.note || '' })])); });
    else cond.appendChild(h('p', { text: 'Нет.' }));
    pane.appendChild(cond);
    function cells(obj, cls) {
      var g = h('div', { class: cls });
      Object.keys(obj || {}).forEach(function (k) { g.appendChild(h('div', { class: 'cell' }, [h('span', { class: 'tag', text: k }), h('span', { class: 'num', text: String(obj[k]) })])); });
      return g;
    }
    pane.appendChild(h('div', {}, [h('div', { class: 'tag', style: 'margin-bottom:6px', text: 'Характеристики' }), cells(s.stats, 'grid4')]));
    pane.appendChild(h('div', {}, [h('div', { class: 'tag', style: 'margin-bottom:6px', text: 'Спасброски' }), cells(s.saves, 'grid3')]));
    var sk = h('div', { class: 'card' }, [h('div', { class: 'tag', text: 'Навыки' })]);
    (s.skills || []).forEach(function (x) { sk.appendChild(h('div', { class: 'row' }, [h('span', { text: x.name }), h('span', { text: '+' + x.bonus })])); });
    pane.appendChild(sk);
    return pane;
  }

  function gearPane(c) {
    var s = (c.character || {}).sheet;
    var pane = h('div', { class: 'pane' });
    if (!s) { pane.appendChild(h('div', { class: 'card' }, [h('p', { text: 'Лист персонажа ещё не опубликован ведущим.' })])); return pane; }
    function list(title, items) {
      if (!(items || []).length) return;
      var g = h('div', { class: 'card' }, [h('div', { class: 'tag', text: title + ' · ' + items.length })]);
      items.forEach(function (x) { g.appendChild(h('div', { class: 'row' }, [h('span', { text: x.name }), h('span', { class: 'tag', text: x.note || '' })])); });
      pane.appendChild(g);
    }
    var res = s.resources || {};
    if (res.credits != null) pane.appendChild(h('div', { class: 'card' }, [h('div', { class: 'row' }, [h('span', { class: 'tag', text: 'Кредиты' }), h('b', { style: 'font-size:20px', text: res.credits + ' cr' })])]));
    var sh = s.ship;
    if (sh) {
      var card = h('div', { class: 'card ship' }, [
        h('div', { class: 'tag', text: 'Текущий корабль' }),
        h('h2', { text: sh.name || '—' }),
        sh.status ? h('div', { class: 'tag', text: sh.status }) : null,
        sh.role ? h('div', { class: 'row' }, [h('span', { class: 'tag', text: 'Должность' }), h('span', { text: sh.role })]) : null,
        sh.crew ? h('div', { class: 'row' }, [h('span', { class: 'tag', text: 'Экипаж' }), h('span', { text: sh.crew })]) : null,
        sh.terms ? h('div', { class: 'row' }, [h('span', { class: 'tag', text: 'Условия' }), h('span', { text: sh.terms })]) : null,
        sh.debt != null ? h('div', { class: 'row' }, [h('span', { class: 'tag', text: 'Долг корабля' }), h('b', { text: sh.debt + ' cr' })]) : null
      ].filter(Boolean));
      if ((sh.systems || []).length) {
        card.appendChild(h('div', { class: 'tag', style: 'margin-top:10px', text: 'Системы и оборудование' }));
        sh.systems.forEach(function (x) { card.appendChild(h('div', { class: 'row' }, [h('span', { text: x.name }), h('span', { class: 'tag', text: x.note || '' })])); });
      }
      pane.appendChild(card);
    }
    list('Снаряжение при себе', s.equipment);
    list('Частоты и личные коды', s.codes);
    list('Ключи, лицензии, статусы', s.documents);
    list('Имущество и доли', s.property);
    if ((s.patches || []).length || (s.keepsakes || []).length) {
      var p = h('div', { class: 'card' }, [h('div', { class: 'tag', text: 'Нашивки и памятное' })]);
      var badges = h('div', { class: 'patches' });
      (s.patches || []).forEach(function (x) { badges.appendChild(h('div', { class: 'patch' }, [h('b', { text: x.name }), x.note ? h('span', { text: x.note }) : null].filter(Boolean))); });
      p.appendChild(badges);
      (s.keepsakes || []).forEach(function (x) { p.appendChild(h('div', { class: 'row' }, [h('span', { text: x.name }), h('span', { class: 'tag', text: x.note || '' })])); });
      pane.appendChild(p);
    }
    return pane;
  }

  var diceStates = {};
  function verdictOf(L) {
    if (!L || !L.target) return '';
    var v0 = L.vals[0], dbl = v0 % 11 === 0, ok = v0 <= L.target;
    return (ok ? (dbl ? 'КРИТИЧЕСКИЙ УСПЕХ' : 'УСПЕХ') : (dbl ? 'КРИТИЧЕСКИЙ ПРОВАЛ · +1 СТРЕСС' : 'ПРОВАЛ · +1 СТРЕСС')) + ' (цель ' + L.target + ')';
  }
  function dicePane(c) {
    var s = (c.character || {}).sheet || {};
    var dkey = (c.id || '') + '|' + (c.meId || '');
    var diceState = diceStates[dkey] || (diceStates[dkey] = { die: 100, count: 1, adv: 0, base: null, skillIdx: 0, last: null, history: [], share: true });
    var pane = h('div', { class: 'pane' });
    function rerender() { var p = dicePane(c); pane.replaceWith(p); }
    var dice = h('div', { class: 'grid4', role: 'group', 'aria-label': 'Кубик' });
    [100, 20, 10, 5].forEach(function (d) {
      dice.appendChild(h('button', { type: 'button', class: 'btn', 'aria-pressed': diceState.die === d ? 'true' : 'false', text: 'd' + d,
        onclick: function () { diceState.die = d; if (d === 100) diceState.count = 1; diceState.last = null; rerender(); } }));
    });
    pane.appendChild(h('div', {}, [h('div', { class: 'tag', style: 'margin-bottom:6px', text: 'Кубик' }), dice]));
    pane.appendChild(h('div', { class: 'row', style: 'align-items:center' }, [
      h('span', { class: 'tag', text: 'Сколько' }),
      h('span', { style: 'display:flex;align-items:center;gap:8px' }, [
        h('button', { type: 'button', class: 'btn', 'aria-label': 'Меньше кубиков', text: '−', onclick: function () { diceState.count = Math.max(1, diceState.count - 1); rerender(); } }),
        h('b', { style: 'font-size:22px;min-width:28px;text-align:center', text: String(diceState.count) }),
        h('button', { type: 'button', class: 'btn', 'aria-label': 'Больше кубиков', text: '+', onclick: function () { diceState.count = Math.min(10, diceState.count + 1); diceState.adv = 0; rerender(); } })
      ])
    ]));
    if (diceState.count === 1) {
      var ac = h('div', { class: 'grid3', role: 'group', 'aria-label': 'Преимущество или помеха' });
      [[-1, '[−] Помеха'], [0, 'Обычный'], [1, '[+] Преимущество']].forEach(function (b) {
        ac.appendChild(h('button', { type: 'button', class: 'btn', 'aria-pressed': diceState.adv === b[0] ? 'true' : 'false', text: b[1],
          onclick: function () { diceState.adv = b[0]; rerender(); } }));
      });
      pane.appendChild(h('div', {}, [h('div', { class: 'tag', style: 'margin-bottom:6px', text: 'Режим · [+] и [−]: два кубика, берётся лучший или худший' }), ac]));
    }
    var target = 0;
    if (diceState.die === 100) {
      var bases = [['без цели', null]];
      Object.keys(s.stats || {}).forEach(function (k) { bases.push([k + ' ' + s.stats[k], s.stats[k]]); });
      Object.keys(s.saves || {}).forEach(function (k) { bases.push([k + ' ' + s.saves[k], s.saves[k]]); });
      var bc = h('div', { class: 'chips', style: 'flex-wrap:wrap', role: 'group', 'aria-label': 'Характеристика или спасбросок' });
      bases.forEach(function (b) {
        bc.appendChild(h('button', { type: 'button', class: 'chip', 'aria-pressed': diceState.base === b[1] ? 'true' : 'false', text: b[0],
          onclick: function () { diceState.base = b[1]; if (b[1] === null) diceState.skillIdx = 0; diceState.count = 1; rerender(); } }));
      });
      pane.appendChild(h('div', {}, [h('div', { class: 'tag', style: 'margin-bottom:6px', text: 'Проверка: основа' }), bc]));
      if (diceState.base !== null) {
        var sc = h('div', { class: 'chips', style: 'flex-wrap:wrap', role: 'group', 'aria-label': 'Навык' });
        var skillOpts = [['без навыка', 0]].concat((s.skills || []).map(function (x) { return [x.name + ' +' + x.bonus, x.bonus]; }));
        skillOpts.forEach(function (b, i) {
          sc.appendChild(h('button', { type: 'button', class: 'chip', 'aria-pressed': diceState.skillIdx === i ? 'true' : 'false', text: b[0],
            onclick: function () { diceState.skillIdx = i; rerender(); } }));
        });
        pane.appendChild(h('div', {}, [h('div', { class: 'tag', style: 'margin-bottom:6px', text: 'Навык' }), sc]));
        target = diceState.base + (skillOpts[diceState.skillIdx] || skillOpts[0])[1];
      }
    }
    function one() { return diceState.die === 100 ? Math.floor(Math.random() * 100) : 1 + Math.floor(Math.random() * diceState.die); }
    // Mothership 1e: [+] roll two dice, keep the better; [-] keep the worse.
    // d100 check: better = higher outcome (crit success > success > failure > crit failure), then lower roll.
    // d100 without target: better = lower (roll-under). Other dice: better = higher.
    function rank(v, t) { var dbl = v % 11 === 0, ok = v <= t; return ok ? (dbl ? 3 : 2) : (dbl ? 0 : 1); }
    function better(a, b, t) {
      if (diceState.die === 100) {
        if (t) { var ra = rank(a, t), rb = rank(b, t); if (ra !== rb) return ra > rb ? a : b; }
        return Math.min(a, b);
      }
      return Math.max(a, b);
    }
    var advTxt = diceState.adv > 0 ? ' [+]' : diceState.adv < 0 ? ' [−]' : '';
    var formula = diceState.count + 'd' + diceState.die + advTxt + (target ? ' · цель ' + target : '');
    pane.appendChild(h('button', { type: 'button', class: 'act big', text: 'БРОСИТЬ ' + formula, onclick: function () {
      var vals = [], total = 0, pair = null;
      if (diceState.count === 1 && diceState.adv !== 0) {
        var a = one(), b = one(), best = better(a, b, target);
        var keep = diceState.adv > 0 ? best : (best === a ? b : a);
        pair = [a, b]; vals = [keep]; total = keep;
      } else {
        for (var i = 0; i < diceState.count; i++) { var v = one(); vals.push(v); total += v; }
      }
      diceState.last = { vals: vals, total: total, target: target, die: diceState.die, pair: pair, adv: diceState.adv };
      var f2 = function (v) { return diceState.die === 100 && v < 10 ? '0' + v : String(v); };
      var rtxt = pair ? f2(pair[0]) + ' · ' + f2(pair[1]) + ' → ' + f2(vals[0]) : vals.map(f2).join('+') + (vals.length > 1 ? ' = ' + total : '');
      diceState.history.unshift({ f: formula, r: rtxt });
      diceState.history = diceState.history.slice(0, 8);
      if (Live.room && diceState.share) Live.roll({ who: (c.character || {}).name || '—', pc: c.meId || '', f: formula, r: rtxt, v: verdictOf(diceState.last) });
      rerender();
    } }));
    var L = diceState.last, show = '--', verdict = '', vstyle = 'color:#C08A00', pairTxt = '';
    if (L) {
      var fmt = function (v) { return L.die === 100 && v < 10 ? '0' + v : String(v); };
      show = L.vals.length > 1 ? String(L.total) : fmt(L.vals[0]);
      if (L.pair) pairTxt = (L.adv > 0 ? '[+] ' : '[−] ') + fmt(L.pair[0]) + ' и ' + fmt(L.pair[1]) + ' → ' + (L.adv > 0 ? 'лучший ' : 'худший ') + fmt(L.vals[0]);
      if (L.target) {
        verdict = verdictOf(L);
        vstyle = 'color:' + (L.vals[0] <= L.target ? '#FFB000' : '#FF8A5E');
      } else if (L.vals.length > 1) verdict = L.vals.map(fmt).join(' · ');
    }
    pane.appendChild(h('div', { class: 'card result', role: 'status', 'aria-live': 'polite' }, [h('div', { class: 'total', text: show }), pairTxt ? h('div', { class: 'tag', text: pairTxt }) : null, h('div', { class: 'tag', style: vstyle, text: verdict })].filter(Boolean)));
    var hist = h('div', { class: 'hist' }, [h('div', { class: 'tag', style: 'margin-bottom:6px', text: 'История' })]);
    diceState.history.forEach(function (x) { hist.appendChild(h('div', { class: 'row' }, [h('span', { text: x.f }), h('span', { text: x.r })])); });
    pane.appendChild(hist);
    if (Live.room) {
      var log = h('div', { class: 'hist shared', role: 'log', 'aria-live': 'polite' }, [
        h('div', { class: 'row', style: 'border:0' }, [
          h('span', { class: 'tag', text: 'Общий лог отряда · ' + (Live.on ? '● связь' : '○ нет связи') }),
          h('button', { type: 'button', class: 'chip', 'aria-pressed': diceState.share ? 'true' : 'false',
            text: diceState.share ? 'мои броски: всем' : 'мои броски: скрыто', onclick: function () { diceState.share = !diceState.share; rerender(); } })
        ])
      ]);
      var keys = Object.keys(Live.rolls || {}).sort().reverse().slice(0, 25);
      if (!keys.length) log.appendChild(h('p', { text: 'Пока никто не бросал.' }));
      keys.forEach(function (k) {
        var x = Live.rolls[k] || {}, mine = c.meId && x.pc === c.meId;
        var t = typeof x.t === 'number' ? new Date(x.t) : null;
        var hhmm = t ? ('0' + t.getHours()).slice(-2) + ':' + ('0' + t.getMinutes()).slice(-2) + ' ' : '';
        log.appendChild(h('div', { class: 'row' + (mine ? ' me' : '') }, [
          h('span', {}, [h('span', { class: 'tag', text: hhmm }), h('b', { text: String(x.who || '—') }), h('span', { text: ' · ' + String(x.f || '') })]),
          h('span', { style: 'text-align:right' }, [h('span', { text: String(x.r || '') }), x.v ? h('div', { class: 'tag', style: /ПРОВАЛ/.test(x.v) ? 'color:#FF8A5E' : '', text: String(x.v) }) : null].filter(Boolean))
        ]));
      });
      pane.appendChild(log);
    }
    return pane;
  }

  // ---------- table: the shared scene chat (players write, the host relays to the LLM Warden) ----------
  var tableDraft = {}, wardenDraft = '';
  function fmtRoll(x) { return '⚄ ' + (x.who || '—') + ': ' + (x.f || '') + ' → ' + (x.r || '') + (x.v ? ' · ' + x.v : ''); }
  function feedItems() {
    var out = [];
    Object.keys(Live.table || {}).forEach(function (k) { var x = Live.table[k]; if (x && x.text) out.push({ k: k, kind: x.role === 'warden' ? 'warden' : 'player', x: x }); });
    Object.keys(Live.rolls || {}).forEach(function (k) { if (Live.rolls[k]) out.push({ k: k, kind: 'roll', x: Live.rolls[k] }); });
    return out.sort(function (a, b) { return a.k < b.k ? -1 : a.k > b.k ? 1 : 0; });
  }
  // What the host pastes into the Warden chat: every player message and roll after the last hand-off.
  function handoffText() {
    var mark = Live.tablemark || '', items = feedItems().filter(function (it) { return it.kind !== 'warden' && it.k > mark; });
    if (!items.length) return null;
    var lines = items.map(function (it) { return it.kind === 'roll' ? fmtRoll(it.x) : '[' + (it.x.who || '—') + '] ' + it.x.text; });
    return { text: 'СТОЛ — новые сообщения игроков:\n' + lines.join('\n'), last: items[items.length - 1].k, n: items.length };
  }
  function copyText(text) {
    if (navigator.clipboard && window.isSecureContext) return navigator.clipboard.writeText(text);
    var ta = h('textarea', { style: 'position:fixed;opacity:0' }); ta.value = text; document.body.appendChild(ta); ta.select();
    try { document.execCommand('copy'); } catch (_) {}
    ta.remove(); return Promise.resolve();
  }
  function tablePane(c) {
    var pane = h('div', { class: 'pane table' });
    if (!Live.room) {
      pane.appendChild(h('div', { class: 'card' }, [h('h2', { text: 'Стол не подключён' }),
        h('p', { text: 'Общий стол работает через живую синхронизацию. Ведущий включает её один раз — инструкция в «portal/Live Sync.md».' })]));
      return pane;
    }
    var host = store('m1.host') === '1';
    var me = (c.character || {}).name || '—', dkey = (c.id || '') + '|' + (c.meId || '');
    var feed = h('div', { class: 'feed', role: 'log', 'aria-live': 'polite', 'aria-label': 'Стол' });
    var hostInfo = h('span', { class: 'tag' });
    function renderFeed() {
      var atBottom = feed.scrollHeight - feed.scrollTop - feed.clientHeight < 40;
      clear(feed);
      var mark = Live.tablemark || '', items = feedItems();
      if (!items.length) feed.appendChild(h('p', { class: 'tag', text: Live.on ? 'Стол пуст. Опишите, что делает ваш персонаж.' : 'Подключение…' }));
      items.forEach(function (it) {
        var x = it.x;
        if (it.kind === 'roll') { feed.appendChild(h('div', { class: 'msg roll', text: fmtRoll(x) })); return; }
        var mine = c.meId && x.pc === c.meId;
        feed.appendChild(h('div', { class: 'msg ' + it.kind + (mine ? ' me' : '') }, [
          h('div', { class: 'tag' }, [it.kind === 'warden' ? 'ВЕДУЩИЙ' : String(x.who || '—'),
            it.kind === 'player' ? (it.k > mark ? ' · ждёт ведущего' : ' · ✓ передано') : '']),
          h('div', { class: 'txt', text: String(x.text) })
        ]));
      });
      if (atBottom || !feed.dataset.seen) { feed.scrollTop = feed.scrollHeight; feed.dataset.seen = '1'; }
      var ho = handoffText();
      hostInfo.textContent = ho ? 'новых для ведущего: ' + ho.n : 'всё передано ведущему';
    }
    pane.updateFeed = renderFeed;

    pane.appendChild(h('div', { class: 'row', style: 'align-items:center' }, [
      h('span', { class: 'tag', text: 'Стол · ' + (Live.on ? '● связь' : '○ нет связи') }),
      h('button', { type: 'button', class: 'chip', 'aria-pressed': host ? 'true' : 'false', text: host ? 'я хост' : 'я игрок',
        title: 'Хост пересылает сообщения ведущему в чат Claude', onclick: function () { store('m1.host', host ? '0' : '1'); var np = tablePane(c); pane.replaceWith(np); pane.updateFeed = function () { np.updateFeed(); }; } })
    ]));
    pane.appendChild(feed);

    var box = h('textarea', { class: 'say', rows: '3', maxlength: '2000', placeholder: 'Что делает ' + me + '? Реплики — в кавычках.', 'aria-label': 'Действие персонажа' });
    box.value = tableDraft[dkey] || '';
    box.addEventListener('input', function () { tableDraft[dkey] = box.value; });
    function send() {
      var t = box.value.trim(); if (!t) return;
      Live.say({ who: me, pc: c.meId || '', role: 'player', text: t });
      box.value = ''; tableDraft[dkey] = ''; feed.dataset.seen = '';
    }
    box.addEventListener('keydown', function (e) { if (e.key === 'Enter' && (e.ctrlKey || e.metaKey)) { e.preventDefault(); send(); } });
    pane.appendChild(box);
    var SR = window.SpeechRecognition || window.webkitSpeechRecognition;
    var sendBtn = h('button', { type: 'button', class: 'act big', text: 'ОТПРАВИТЬ НА СТОЛ · ' + me.toUpperCase(), onclick: function () { stopVoice(); send(); } });
    var rec = null, voiceMsg = h('p', { class: 'tag', role: 'status' });
    function stopVoice() { if (rec) { try { rec.stop(); } catch (_) {} } }
    if (SR) {
      var mic = h('button', { type: 'button', class: 'btn mic', 'aria-pressed': 'false', 'aria-label': 'Голосовой ввод', text: '🎙 ГОЛОС' });
      mic.onclick = function () {
        if (rec) { stopVoice(); return; }
        var base = box.value ? box.value.replace(/\s*$/, ' ') : '';
        rec = new SR(); rec.lang = 'ru-RU'; rec.continuous = true; rec.interimResults = true;
        rec.onresult = function (e) {
          var fin = '', tmp = '';
          for (var i = 0; i < e.results.length; i++) { if (e.results[i].isFinal) fin += e.results[i][0].transcript; else tmp += e.results[i][0].transcript; }
          box.value = base + fin + tmp; tableDraft[dkey] = box.value;
        };
        rec.onerror = function (e) {
          voiceMsg.textContent = e.error === 'not-allowed' || e.error === 'service-not-allowed' ? 'Нет доступа к микрофону — разрешите его для сайта в настройках браузера.' :
            e.error === 'no-speech' ? 'Ничего не услышал.' : 'Голосовой ввод: ошибка ' + e.error;
        };
        rec.onend = function () { rec = null; mic.setAttribute('aria-pressed', 'false'); mic.textContent = '🎙 ГОЛОС'; if (!/ошибка|доступа|услышал/.test(voiceMsg.textContent)) voiceMsg.textContent = ''; };
        try { rec.start(); mic.setAttribute('aria-pressed', 'true'); mic.textContent = '■ СТОП'; voiceMsg.textContent = 'Говорите… текст можно поправить перед отправкой.'; }
        catch (err) { rec = null; voiceMsg.textContent = 'Голосовой ввод не запустился.'; }
      };
      pane.appendChild(h('div', { class: 'voice' }, [mic, sendBtn]));
      pane.appendChild(voiceMsg);
    } else {
      pane.appendChild(sendBtn);
      pane.appendChild(h('p', { class: 'tag', text: 'Голосом: нажмите 🎤 на клавиатуре телефона.' }));
    }

    if (host) {
      var hb = h('div', { class: 'card hostbox' }, [h('div', { class: 'row' }, [h('span', { class: 'tag', text: 'Хост · связь с ведущим' }), hostInfo])]);
      var copied = h('p', { class: 'tag', role: 'status' });
      hb.appendChild(h('button', { type: 'button', class: 'act', text: '⧉ СКОПИРОВАТЬ ДЛЯ ВЕДУЩЕГО', onclick: function () {
        var ho = handoffText();
        if (!ho) { copied.textContent = 'Новых сообщений нет.'; return; }
        copyText(ho.text).then(function () { Live.markHanded(ho.last); copied.textContent = 'Скопировано (' + ho.n + '). Вставьте в чат ведущего.'; });
      } }));
      hb.appendChild(copied);
      var wb = h('textarea', { class: 'say', rows: '5', maxlength: '8000', placeholder: 'Вставьте сюда ответ ведущего из чата Claude', 'aria-label': 'Ответ ведущего' });
      wb.value = wardenDraft;
      wb.addEventListener('input', function () { wardenDraft = wb.value; });
      hb.appendChild(wb);
      hb.appendChild(h('button', { type: 'button', class: 'act', text: '▶ ОПУБЛИКОВАТЬ ОТВЕТ ВЕДУЩЕГО', onclick: function () {
        var t = wb.value.trim(); if (!t) return;
        Live.say({ who: 'Ведущий', pc: '', role: 'warden', text: t });
        wb.value = ''; wardenDraft = ''; feed.dataset.seen = '';
      } }));
      pane.appendChild(hb);
    }
    renderFeed();
    return pane;
  }

  // ---------- character creation (Mothership 1e) — new characters live in Firebase until the Warden writes them to the wiki ----------
  // Tables mirror 03-Campaigns/Character Creation.md — change both together.
  var STAT_KEYS = [['STR', 'Сила'], ['SPD', 'Скорость'], ['INT', 'Интеллект'], ['CBT', 'Бой']];
  var SAVE_KEYS = [['Sanity', 'Рассудок'], ['Fear', 'Страх'], ['Body', 'Тело']];
  var SKILLS = {
    T: ['Linguistics', 'Zoology', 'Botany', 'Geology', 'Industrial Equipment', 'Jury-Rigging', 'Chemistry', 'Computers', 'Zero-G',
        'Mathematics', 'Art', 'Archaeology', 'Theology', 'Military Training', 'Rimwise', 'Athletics'],
    E: ['Psychology', 'Pathology', 'Field Medicine', 'Ecology', 'Asteroid Mining', 'Mechanical Repair', 'Explosives', 'Pharmacology',
        'Hacking', 'Piloting', 'Physics', 'Mysticism', 'Wilderness Survival', 'Firearms', 'Hand-to-Hand Combat'],
    M: ['Sophontology', 'Exobiology', 'Surgery', 'Planetology', 'Robotics', 'Engineering', 'Cybernetics', 'Artificial Intelligence',
        'Hyperspace', 'Xenoesotericism', 'Command']
  };
  var TIER = { T: ['Trained', 10], E: ['Expert', 15], M: ['Master', 20] };
  // Skill tree of the Player's Survival Guide 1e: to take an Expert or Master skill you need at least one of these.
  var PREREQ = {
    'Psychology': ['Linguistics', 'Zoology', 'Botany'], 'Pathology': ['Zoology', 'Botany'], 'Field Medicine': ['Zoology', 'Botany'],
    'Ecology': ['Botany', 'Geology'], 'Asteroid Mining': ['Geology', 'Industrial Equipment'], 'Mechanical Repair': ['Industrial Equipment', 'Jury-Rigging'],
    'Explosives': ['Jury-Rigging', 'Chemistry', 'Military Training'], 'Pharmacology': ['Chemistry'], 'Hacking': ['Computers'], 'Piloting': ['Zero-G'],
    'Physics': ['Mathematics'], 'Mysticism': ['Art', 'Archaeology', 'Theology'], 'Wilderness Survival': ['Botany', 'Military Training'],
    'Firearms': ['Military Training', 'Rimwise'], 'Hand-to-Hand Combat': ['Military Training', 'Rimwise', 'Athletics'],
    'Sophontology': ['Psychology'], 'Exobiology': ['Pathology'], 'Surgery': ['Pathology', 'Field Medicine'], 'Planetology': ['Ecology', 'Asteroid Mining'],
    'Robotics': ['Mechanical Repair'], 'Engineering': ['Mechanical Repair'], 'Cybernetics': ['Mechanical Repair'], 'Artificial Intelligence': ['Hacking'],
    'Hyperspace': ['Piloting', 'Physics', 'Mysticism'], 'Xenoesotericism': ['Mysticism'], 'Command': ['Piloting', 'Firearms']
  };
  function hasPrereq(skill, owned) { var need = PREREQ[skill]; return !need || need.some(function (x) { return owned.indexOf(x) >= 0; }); }
  var CLASSES = {
    Teamster: { ru: 'Рабочий', blurb: 'Техника, корабли, тяжёлая работа. Ровный по всем статам.',
      stats: { STR: 5, SPD: 5, INT: 5, CBT: 5 }, saves: { Sanity: 10, Fear: 10, Body: 10 }, wounds: 2,
      skills: ['Industrial Equipment', 'Zero-G'], bonus: [{ T: 1, E: 1 }],
      trauma: 'Раз за сессию может взять [+] на проверку паники.',
      kits: [['Vaccsuit', 'Лом', 'Ремкомплект скафандра', 'Фонарь', 'Сигнальные шашки ×2'],
        ['Hazard Suit', 'Плазменный резак', 'Мультиметр', 'Страховочный трос с карабином'],
        ['Комбинезон техника', 'Гидравлический ключ', 'Сканер повреждений', 'Рация ближнего радиуса'],
        ['Комбинезон', 'Ручная лебёдка', 'Магнитные ботинки', 'Термос', 'Ящик инструментов'],
        ['Vaccsuit', 'Строительный гвоздемёт', 'Пена-герметик ×3', 'Аварийный маячок']] },
    Marine: { ru: 'Морпех', blurb: 'Бой и тактика. Держит страх, но его паника заразна.',
      stats: { CBT: 10 }, saves: { Body: 10, Fear: 20 }, wounds: 3,
      skills: ['Military Training', 'Athletics'], bonus: [{ E: 1 }, { T: 2 }],
      trauma: 'Когда паникует — все союзники рядом делают спасбросок Страха.',
      kits: [['Бронежилет', 'Штурмовая винтовка (3 магазина)', 'Нож', 'Медпакет'],
        ['Боевой скафандр', 'Дробовик (12 патронов)', 'Рация', 'Фонарь на ствол'],
        ['Бронежилет', 'Пистолет (2 обоймы)', 'Шоковая дубинка', 'Наручники', 'Бинокль'],
        ['Комбинезон', 'Импульсная винтовка (1 батарея)', 'Гранаты ×2', 'Сухпай на 3 дня'],
        ['Боевой скафандр', 'Огнемёт (1 баллон)', 'Противогаз', 'Сигнальный пистолет']] },
    Scientist: { ru: 'Учёный', blurb: 'Интеллект и одна глубокая специализация до Master.',
      stats: { INT: 10 }, plus5: true, saves: { Sanity: 30 }, wounds: 2,
      skills: [], chain: true, bonus: [{ T: 1 }],
      trauma: 'Когда проваливает спасбросок Рассудка — все союзники рядом получают +1 Стресс.',
      kits: [['Лабораторный халат', 'Портативный анализатор', 'Пробирки и контейнеры', 'Перчатки'],
        ['Vaccsuit', 'Медсумка (stimpak ×2)', 'Скальпель', 'Автоинъектор'],
        ['Комбинезон', 'Планшет с базой данных', 'Дрон-разведчик', 'Фонарь'],
        ['Hazard Suit', 'Газоанализатор', 'Пробоотборник', 'Стерильные контейнеры ×2'],
        ['Халат', 'Полевой микроскоп', 'Препарат «спокойствие» ×3', 'Личный журнал']] },
    Android: { ru: 'Андроид', blurb: 'Холодный разум. Не боится — но тревожит людей рядом.',
      stats: { INT: 20 }, minus10: true, saves: { Fear: 60 }, wounds: 3,
      skills: ['Linguistics', 'Computers', 'Mathematics'], bonus: [{ E: 1 }, { T: 2 }],
      trauma: 'Союзники рядом делают спасброски Страха с [−].',
      kits: [['Комбинезон', 'Интерфейсный кабель', 'Планшет', 'Ремкомплект синтетика'],
        ['Vaccsuit', 'Взломщик замков', 'Фонарь', 'Бухта кабеля'],
        ['Комбинезон техника', 'Сканер сигналов', 'Пистолет (1 обойма)'],
        ['Деловой костюм', 'Коммуникатор с шифрованием', 'Кредитный чип (+50 кр)'],
        ['Скафандр', 'Лом', 'Тепловизор', 'Запасной блок питания']] }
  };
  var TRINKETS = ['Пропуск на станцию, которой больше нет', 'Чужие армейские жетоны', 'Голографическая открытка с морем, которое никто не видел',
    'Пустая гильза на шнурке', 'Стеклянный шарик с песком другой планеты', 'Кольцо, которое не снимается', 'Детский рисунок корабля, сложенный в восемь раз',
    'Монета колонии, отменённой до запуска', 'Обрывок контракта с вашей подписью', 'Зажигалка без топлива', 'Аудиокассета, которую вы ни разу не слушали',
    'Ключ-карта без надписи', 'Зуб в капсуле', 'Чётки из гаек', 'Фото экипажа, где одно лицо вырезано', 'Колода карт, не хватает одной',
    'Медаль «За спасение на воде»', 'Маленький кактус в банке из-под консервов', 'Сломанные часы, всегда показывают 03:17', 'Записка «не верь ему», почерк ваш'];
  var PATCHES = ['НЕ ТРОГАЙ МОЙ ШЛЕМ', 'Череп с гаечными ключами', 'СВЕТ В КОНЦЕ ШЛЮЗА', 'Кот в скафандре', 'ПЕРВЫМ ВХОЖУ — ПОСЛЕДНИМ ВЫХОЖУ',
    'Улыбающееся солнце', 'СПРОСИ МЕНЯ ПРО ТОТ РЕЙС', 'Песочные часы', 'ДВОЙНАЯ СМЕНА', 'Красный крест', 'БЕЗ ИСПЫТАТЕЛЬНОГО СРОКА', 'Глаз в треугольнике',
    'Я ВЫЖИЛ НА ДЕЖУРСТВЕ', 'Сердце на батарейке', 'ТИШЕ, ОНО СЛУШАЕТ', 'Якорь', 'НЕ ЖЕНАТ НА ЭТОЙ РАБОТЕ', 'Звезда со сломанным лучом',
    'ЧИНЮ ВСЁ, КРОМЕ СЕБЯ', 'Пустая нашивка — сорвали прежнюю'];

  function d(n) { return 1 + Math.floor(Math.random() * n); }
  function newDraft() { return { step: 0, cls: null, stats: null, saves: null, statRolls: {}, saveRolls: {}, hp: null, pick5: null, pick10: null,
    bonusMode: 0, picks: { T: [], E: [], M: [] }, chain: { T: null, E: null, M: null }, kit: null, credits: null, trinket: null, patch: null, name: '', look: '', bond: '' }; }

  function finalSheet(dr) {
    var C = CLASSES[dr.cls], stats = {}, saves = {};
    STAT_KEYS.forEach(function (k) {
      stats[k[0]] = dr.stats[k[0]] + (C.stats[k[0]] || 0) + (C.plus5 && dr.pick5 === k[0] ? 5 : 0) - (C.minus10 && dr.pick10 === k[0] ? 10 : 0);
    });
    SAVE_KEYS.forEach(function (k) { saves[k[0]] = dr.saves[k[0]] + (C.saves[k[0]] || 0); });
    var skills = C.skills.map(function (n) { return { name: n, bonus: 10 }; });
    if (C.chain) ['T', 'E', 'M'].forEach(function (t) { if (dr.chain[t]) skills.push({ name: dr.chain[t], bonus: TIER[t][1] }); });
    ['T', 'E', 'M'].forEach(function (t) { dr.picks[t].forEach(function (n) { skills.push({ name: n, bonus: TIER[t][1] }); }); });
    return {
      stats: stats, saves: saves, health: { current: dr.hp, max: dr.hp }, wounds: { current: 0, max: C.wounds }, stress: 2,
      skills: skills,
      equipment: (C.kits[dr.kit] || []).map(function (n) { return { name: n }; }),
      resources: { credits: dr.credits },
      patches: dr.patch != null ? [{ name: PATCHES[dr.patch] }] : [],
      keepsakes: dr.trinket != null ? [{ name: TRINKETS[dr.trinket], note: 'безделушка' }] : []
    };
  }
  function bonusNeed(dr) { var C = CLASSES[dr.cls]; return C.bonus[Math.min(dr.bonusMode, C.bonus.length - 1)]; }
  // Skills the character has below a tier (class skills, the scientist's branch, bonus picks of lower tiers).
  function ownedBelow(dr, tier) {
    var C = CLASSES[dr.cls], out = C.skills.slice();
    if (C.chain) { if (dr.chain.T) out.push(dr.chain.T); if (tier === 'M' && dr.chain.E) out.push(dr.chain.E); }
    out = out.concat(dr.picks.T);
    if (tier === 'M') out = out.concat(dr.picks.E);
    return out;
  }
  // After a change lower in the tree, drop picks that lost their prerequisite.
  function pruneSkills(dr) {
    var C = CLASSES[dr.cls]; if (!C) return;
    if (C.chain) {
      if (dr.chain.E && !(dr.chain.T && (PREREQ[dr.chain.E] || []).indexOf(dr.chain.T) >= 0)) dr.chain.E = null;
      if (dr.chain.M && !(dr.chain.E && (PREREQ[dr.chain.M] || []).indexOf(dr.chain.E) >= 0)) dr.chain.M = null;
    }
    dr.picks.E = dr.picks.E.filter(function (n) { return hasPrereq(n, ownedBelow(dr, 'E')); });
    dr.picks.M = dr.picks.M.filter(function (n) { return hasPrereq(n, ownedBelow(dr, 'M')); });
  }
  function skillsDone(dr) {
    var C = CLASSES[dr.cls], need = bonusNeed(dr);
    pruneSkills(dr);
    if (C.chain && !(dr.chain.T && dr.chain.E && dr.chain.M)) return false;
    return ['T', 'E', 'M'].every(function (t) { return dr.picks[t].length === (need[t] || 0); });
  }
  // The wiki note for the Warden to commit: frontmatter + sheet (JSON is valid YAML flow).
  function wikiNote(ch) {
    var C = CLASSES[ch['class']] || {};
    return '---\nid: char-' + String(ch.name).toLowerCase().replace(/[^a-zа-яё0-9]+/gi, '-').replace(/^-|-$/g, '') +
      '\ntype: character\nname: ' + JSON.stringify(ch.name) + '\nclass: ' + ch['class'] + '\nvisibility: public\ncanon_status: draft\n' +
      'player: ' + JSON.stringify(ch.by || '') + '\nsheet: ' + JSON.stringify(ch.sheet) + '\n---\n# ' + ch.name + '\n\n' +
      (ch.look ? '**Облик:** ' + ch.look + '\n\n' : '') + (ch.bond ? '**Связь:** ' + ch.bond + '\n\n' : '') +
      (C.trauma ? '**Реакция на травму:** ' + C.trauma + '\n\n' : '') + '_Создан в портале, игра ' + (Live.room || '') + '._\n';
  }

  Shell.prototype.creator = function (app) {
    var self = this, key = 'm1.draft.' + (this.game && this.game.code), dr;
    try { dr = JSON.parse(store(key) || 'null'); } catch (_) {}
    if (!dr) dr = newDraft();
    function save() { store(key, JSON.stringify(dr)); }
    function again() { save(); self.build(); window.scrollTo(0, 0); }
    var who = (this.game && this.game.player) || store('m1.player') || '';
    function logRoll(label, formula, txt) { Live.roll({ who: (dr.name || who || 'новый персонаж') + ' · создание', pc: '', f: label + ' ' + formula, r: txt, v: '' }); }

    app.appendChild(h('header', { class: 'top' }, [h('div', {}, [h('h1', { text: 'НОВЫЙ ПЕРСОНАЖ' }),
      h('div', { class: 'tag', style: 'font-size:10px', text: 'игра ' + showCode(this.game.code) + ' · шаг ' + (dr.step + 1) + ' из 5' })])]));
    var main = h('main', { class: 'main' }); app.appendChild(main);
    var pane = h('div', { class: 'pane lobby creator' }); main.appendChild(pane);
    var C = dr.cls ? CLASSES[dr.cls] : null;
    function nav(canNext, nextText) {
      var row = h('div', { class: 'grid2' });
      row.appendChild(h('button', { type: 'button', class: 'btn', text: dr.step ? '← НАЗАД' : '✕ ОТМЕНА', onclick: function () {
        if (dr.step) { dr.step--; again(); } else { self.screen = 'seat'; self.build(); }
      } }));
      row.appendChild(h('button', { type: 'button', class: 'act', disabled: canNext ? null : 'disabled', text: nextText || 'ДАЛЬШЕ →',
        onclick: function () { if (canNext) { dr.step++; again(); } } }));
      pane.appendChild(row);
    }

    if (dr.step === 0) {
      pane.appendChild(h('h2', { text: 'Класс' }));
      pane.appendChild(h('p', { class: 'tag', text: 'Выберите, кем будет ваш персонаж. Характеристики бросаются на следующем шаге.' }));
      Object.keys(CLASSES).forEach(function (k) {
        var x = CLASSES[k];
        pane.appendChild(h('button', { type: 'button', class: 'card pick', 'aria-pressed': dr.cls === k ? 'true' : 'false', onclick: function () {
          if (dr.cls !== k) { dr.cls = k; dr.pick5 = dr.pick10 = null; dr.bonusMode = 0; dr.picks = { T: [], E: [], M: [] }; dr.chain = { T: null, E: null, M: null }; dr.kit = null; }
          again();
        } }, [h('div', { class: 'row' }, [h('h2', { text: k }), h('span', { class: 'tag', text: x.ru })]),
          h('p', { text: x.blurb }), h('p', { class: 'tag', text: 'Травма: ' + x.trauma })]));
      });
      nav(!!dr.cls);
    }

    if (dr.step === 1) {
      pane.appendChild(h('h2', { text: 'Броски' }));
      pane.appendChild(h('p', { class: 'tag', text: 'Один раз, по порядку — как выпало, так и есть. Броски видны всем в общем логе.' }));
      var st = h('div', { class: 'card' }, [h('div', { class: 'tag', text: 'Характеристики · 2d10+25' })]);
      STAT_KEYS.forEach(function (k) {
        var r = dr.statRolls[k[0]], bonus = (C.stats[k[0]] || 0) + (C.plus5 && dr.pick5 === k[0] ? 5 : 0) - (C.minus10 && dr.pick10 === k[0] ? 10 : 0);
        st.appendChild(h('div', { class: 'row' }, [h('span', { text: k[1] }),
          h('span', { class: 'tag', text: r ? r[0] + '+' + r[1] + '+25' + (bonus ? (bonus > 0 ? ' +' : ' ') + bonus : '') : '' }),
          h('b', { class: 'num', text: dr.stats ? String(dr.stats[k[0]] + bonus) : '—' })]));
      });
      if (!dr.stats) st.appendChild(h('button', { type: 'button', class: 'act big', text: '⚄ БРОСИТЬ ХАРАКТЕРИСТИКИ', onclick: function () {
        dr.stats = {}; STAT_KEYS.forEach(function (k) { var a = d(10), b = d(10); dr.statRolls[k[0]] = [a, b]; dr.stats[k[0]] = a + b + 25; logRoll(k[1], '2d10+25', a + '+' + b + '+25 = ' + dr.stats[k[0]]); });
        again();
      } }));
      pane.appendChild(st);
      if (dr.stats && (C.plus5 || C.minus10)) {
        var which = C.plus5 ? 'pick5' : 'pick10';
        var g = h('div', { class: 'chips', role: 'group' }, [h('span', { class: 'tag', text: C.plus5 ? '+5 к одной (учёный):' : '−10 к одной (андроид):' })]);
        STAT_KEYS.forEach(function (k) {
          g.appendChild(h('button', { type: 'button', class: 'chip', 'aria-pressed': dr[which] === k[0] ? 'true' : 'false', text: k[1], onclick: function () { dr[which] = k[0]; again(); } }));
        });
        pane.appendChild(g);
      }
      var sv = h('div', { class: 'card' }, [h('div', { class: 'tag', text: 'Спасброски · 2d10+10' })]);
      SAVE_KEYS.forEach(function (k) {
        var r = dr.saveRolls[k[0]], bonus = C.saves[k[0]] || 0;
        sv.appendChild(h('div', { class: 'row' }, [h('span', { text: k[1] }),
          h('span', { class: 'tag', text: r ? r[0] + '+' + r[1] + '+10' + (bonus ? ' +' + bonus : '') : '' }),
          h('b', { class: 'num', text: dr.saves ? String(dr.saves[k[0]] + bonus) : '—' })]));
      });
      if (dr.stats && !dr.saves) sv.appendChild(h('button', { type: 'button', class: 'act big', text: '⚄ БРОСИТЬ СПАСБРОСКИ', onclick: function () {
        dr.saves = {}; SAVE_KEYS.forEach(function (k) { var a = d(10), b = d(10); dr.saveRolls[k[0]] = [a, b]; dr.saves[k[0]] = a + b + 10; logRoll(k[1], '2d10+10', a + '+' + b + '+10 = ' + dr.saves[k[0]]); });
        again();
      } }));
      pane.appendChild(sv);
      var hp = h('div', { class: 'card' }, [h('div', { class: 'row' }, [h('span', { class: 'tag', text: 'Здоровье · 1d10+10' }), h('b', { class: 'num', text: dr.hp ? String(dr.hp) : '—' })]),
        h('div', { class: 'row' }, [h('span', { class: 'tag', text: 'Раны' }), h('b', { text: String(C.wounds) })]),
        h('div', { class: 'row' }, [h('span', { class: 'tag', text: 'Стресс' }), h('b', { text: '2' })])]);
      if (dr.saves && !dr.hp) hp.appendChild(h('button', { type: 'button', class: 'act big', text: '⚄ БРОСИТЬ ЗДОРОВЬЕ', onclick: function () {
        var a = d(10); dr.hp = a + 10; logRoll('Здоровье', '1d10+10', a + '+10 = ' + dr.hp); again();
      } }));
      pane.appendChild(hp);
      nav(!!(dr.stats && dr.saves && dr.hp && (!C.plus5 || dr.pick5) && (!C.minus10 || dr.pick10)));
    }

    if (dr.step === 2) {
      pane.appendChild(h('h2', { text: 'Навыки' }));
      if (C.skills.length) pane.appendChild(h('div', { class: 'card' }, [h('div', { class: 'tag', text: 'Навыки класса' })]
        .concat(C.skills.map(function (n) { return h('div', { class: 'row' }, [h('span', { text: n }), h('span', { text: '+10' })]); }))));
      if (C.chain) {
        var ch = h('div', { class: 'card' }, [h('div', { class: 'tag', text: 'Специализация учёного: одна ветка по стрелкам дерева — Trained → Expert → Master' })]);
        var chainMsg = h('p', { class: 'tag hint', role: 'status' });
        ['T', 'E', 'M'].forEach(function (t) {
          var g = h('div', { class: 'chips skills' }, [h('span', { class: 'tag', text: TIER[t][0] + ' +' + TIER[t][1] + ':' })]);
          var below = t === 'E' ? dr.chain.T : t === 'M' ? dr.chain.E : null;
          SKILLS[t].forEach(function (n) {
            var ok = t === 'T' || (below && (PREREQ[n] || []).indexOf(below) >= 0);
            g.appendChild(h('button', { type: 'button', class: 'chip' + (ok ? '' : ' locked'), 'aria-pressed': dr.chain[t] === n ? 'true' : 'false', text: n,
              'aria-disabled': ok ? null : 'true',
              onclick: function () {
                if (!ok) { chainMsg.textContent = n + ': нужен ' + (t === 'E' ? 'Trained' : 'Expert') + ' из ветки — ' + (PREREQ[n] || []).join(' или ') + '.'; return; }
                dr.chain[t] = dr.chain[t] === n ? null : n; pruneSkills(dr); again();
              } }));
          });
          ch.appendChild(g);
        });
        ch.appendChild(chainMsg);
        pane.appendChild(ch);
      }
      if (C.bonus.length > 1) {
        var m = h('div', { class: 'chips', role: 'group' }, [h('span', { class: 'tag', text: 'Бонус:' })]);
        C.bonus.forEach(function (b, i) {
          m.appendChild(h('button', { type: 'button', class: 'chip', 'aria-pressed': dr.bonusMode === i ? 'true' : 'false',
            text: Object.keys(b).map(function (t) { return b[t] + ' ' + TIER[t][0]; }).join(' + '),
            onclick: function () { dr.bonusMode = i; dr.picks = { T: [], E: [], M: [] }; again(); } }));
        });
        pane.appendChild(m);
      }
      var need = bonusNeed(dr), taken = C.skills.concat(C.chain ? [dr.chain.T, dr.chain.E, dr.chain.M] : []);
      Object.keys(need).forEach(function (t) {
        var card = h('div', { class: 'card' }, [h('div', { class: 'tag', text: 'Бонусные ' + TIER[t][0] + ' (+' + TIER[t][1] + '): выбрано ' + dr.picks[t].length + ' из ' + need[t] })]);
        var g = h('div', { class: 'chips skills' }), msg = h('p', { class: 'tag hint', role: 'status' });
        var owned = ownedBelow(dr, t);
        SKILLS[t].forEach(function (n) {
          if (taken.indexOf(n) >= 0) return;
          var on = dr.picks[t].indexOf(n) >= 0, ok = t === 'T' || hasPrereq(n, owned);
          g.appendChild(h('button', { type: 'button', class: 'chip' + (ok ? '' : ' locked'), 'aria-pressed': on ? 'true' : 'false', 'aria-disabled': ok ? null : 'true', text: n, onclick: function () {
            if (!ok) { msg.textContent = n + ': сначала нужен один из навыков — ' + PREREQ[n].join(', ') + '.'; return; }
            if (on) dr.picks[t] = dr.picks[t].filter(function (x) { return x !== n; });
            else if (dr.picks[t].length < need[t]) dr.picks[t].push(n);
            else { msg.textContent = 'Уже выбрано ' + need[t] + ' — снимите один, чтобы взять другой.'; return; }
            pruneSkills(dr); again();
          } }));
        });
        card.appendChild(g); card.appendChild(msg); pane.appendChild(card);
      });
      pane.appendChild(h('p', { class: 'tag', text: 'Expert и Master открываются по дереву навыков книги: нужен хотя бы один навык-предпосылка. Притушенные пока недоступны — нажмите, чтобы узнать, что для них нужно. Если снять навык, зависящие от него снимутся сами.' }));
      nav(skillsDone(dr));
    }

    if (dr.step === 3) {
      pane.appendChild(h('h2', { text: 'Снаряжение и мелочи' }));
      var kits = h('div', { class: 'card' }, [h('div', { class: 'row' }, [h('span', { class: 'tag', text: 'Набор ' + dr.cls }),
        h('button', { type: 'button', class: 'chip', text: '⚄ d5', onclick: function () { var r = d(5); dr.kit = r - 1; logRoll('Набор', 'd5', String(r)); again(); } })])]);
      C.kits.forEach(function (k, i) {
        kits.appendChild(h('button', { type: 'button', class: 'pick-line', 'aria-pressed': dr.kit === i ? 'true' : 'false', text: (i + 1) + '. ' + k.join(', '),
          onclick: function () { dr.kit = i; again(); } }));
      });
      pane.appendChild(kits);
      var cr = h('div', { class: 'card' }, [h('div', { class: 'row' }, [h('span', { class: 'tag', text: 'Кредиты · 2d10×10' }), h('b', { class: 'num', text: dr.credits != null ? dr.credits + ' cr' : '—' })])]);
      if (dr.credits == null) cr.appendChild(h('button', { type: 'button', class: 'act', text: '⚄ БРОСИТЬ КРЕДИТЫ', onclick: function () {
        var a = d(10), b = d(10); dr.credits = (a + b) * 10; logRoll('Кредиты', '2d10×10', '(' + a + '+' + b + ')×10 = ' + dr.credits); again();
      } }));
      pane.appendChild(cr);
      [['trinket', 'Безделушка', TRINKETS], ['patch', 'Нашивка', PATCHES]].forEach(function (x) {
        var card = h('div', { class: 'card' }, [h('div', { class: 'row' }, [h('span', { class: 'tag', text: x[1] + ' · d20 или выбрать' }),
          h('button', { type: 'button', class: 'chip', text: '⚄ d20', onclick: function () { var r = d(20); dr[x[0]] = r - 1; logRoll(x[1], 'd20', String(r)); again(); } })])]);
        var sel = h('select', { class: 'field', 'aria-label': x[1], onchange: function (e) { dr[x[0]] = e.target.value === '' ? null : +e.target.value; again(); } });
        sel.appendChild(h('option', { value: '', text: '— выберите —' }));
        x[2].forEach(function (t, i) { var o = h('option', { value: String(i), text: (i + 1) + '. ' + t }); if (dr[x[0]] === i) o.selected = true; sel.appendChild(o); });
        card.appendChild(sel); pane.appendChild(card);
      });
      nav(dr.kit != null && dr.credits != null && dr.trinket != null && dr.patch != null);
    }

    if (dr.step === 4) {
      pane.appendChild(h('h2', { text: 'Кто это' }));
      var name = h('input', { class: 'field', maxlength: '40', placeholder: 'Имя персонажа', 'aria-label': 'Имя персонажа' });
      var look = h('input', { class: 'field', maxlength: '140', placeholder: 'Что в облике замечают первым', 'aria-label': 'Облик' });
      var bond = h('input', { class: 'field', maxlength: '140', placeholder: 'Связь с другим персонажем (необязательно)', 'aria-label': 'Связь' });
      name.value = dr.name; look.value = dr.look; bond.value = dr.bond;
      [[name, 'name'], [look, 'look'], [bond, 'bond']].forEach(function (x) { x[0].addEventListener('input', function () { dr[x[1]] = x[0].value; save(); }); });
      pane.appendChild(h('div', { class: 'card' }, [name, look, bond]));
      var sh = finalSheet(dr);
      var sum = h('div', { class: 'card' }, [h('div', { class: 'tag', text: dr.cls + ' · итог' }),
        h('div', { class: 'row' }, [h('span', { text: STAT_KEYS.map(function (k) { return k[1] + ' ' + sh.stats[k[0]]; }).join(' · ') })]),
        h('div', { class: 'row' }, [h('span', { text: SAVE_KEYS.map(function (k) { return k[1] + ' ' + sh.saves[k[0]]; }).join(' · ') })]),
        h('div', { class: 'row' }, [h('span', { text: 'Здоровье ' + sh.health.max + ' · Раны ' + sh.wounds.max + ' · Стресс 2 · ' + sh.resources.credits + ' cr' })]),
        h('div', { class: 'row' }, [h('span', { text: sh.skills.map(function (x) { return x.name + ' +' + x.bonus; }).join(', ') })])]);
      pane.appendChild(sum);
      var warn = h('p', { class: 'tag', role: 'status', style: 'color:#FF8A5E' });
      pane.appendChild(warn);
      var row = h('div', { class: 'grid2' });
      row.appendChild(h('button', { type: 'button', class: 'btn', text: '← НАЗАД', onclick: function () { dr.step--; again(); } }));
      row.appendChild(h('button', { type: 'button', class: 'act', text: '▶ ГОТОВО, В ИГРУ', onclick: function () {
        var n = (dr.name || '').trim();
        if (!n) { warn.textContent = 'Как зовут персонажа?'; name.focus(); return; }
        var ids = self.characters().map(function (x) { return x.id; });
        if (ids.indexOf(n) >= 0) { warn.textContent = 'Персонаж с таким именем уже есть.'; return; }
        var ch = { name: n, 'class': dr.cls, sheet: sh, look: (dr.look || '').trim(), bond: (dr.bond || '').trim(), by: who, device: deviceId(), created: { '.sv': 'timestamp' } };
        warn.textContent = 'Сохраняю…';
        Live.send('PUT', 'state/newchars/' + encodeURIComponent(fbKey(n)), ch, true).then(function () {
          Live.say({ who: n, pc: n, role: 'player', text: '— новый персонаж: ' + n + ', ' + dr.cls + (ch.look ? '. ' + ch.look : '') + ' —' });
          store(key, ''); self.take(n);
        }).catch(function (e) { warn.textContent = 'Персонаж не сохранён: ' + e.message + '. Черновик цел — можно повторить.'; });
      } }));
      pane.appendChild(row);
    }
  };

  // ---------- app shell ----------
  var NEW_CAMPAIGN = 'new-campaign';
  function Shell(data, mode) {
    this.data = data; this.mode = mode;
    // A blank campaign for a new game: characters are created by the players in the portal.
    if (!data.campaigns.some(function (c) { return c.id === NEW_CAMPAIGN; }))
      data.campaigns.push({ id: NEW_CAMPAIGN, name: 'Новая кампания', blank: true, maps: {}, characters: [], party: [], character: {} });
    data.series = data.series || [];
    var real = data.campaigns.filter(function (c) { return Object.keys(c.maps).length && !c.demo; });
    this.ci = data.campaigns.indexOf(real[0] || data.campaigns[0]);
    if (this.ci < 0) this.ci = 0;
    this.tab = 'map';
    this.pick = {};
    this.app = document.getElementById('app');
    var self = this;
    Live.listener = function () { self.refresh(); };
    // Online game: remembered on this device, or ?game=CODE in the link.
    if (Live.cfg) {
      var saved = null; try { saved = JSON.parse(store('m1.game.' + mode) || 'null'); } catch (_) {}
      var fromUrl = null; try { fromUrl = normCode(new URLSearchParams(location.search).get('game')); } catch (_) {}
      if (fromUrl && (!saved || saved.code !== fromUrl)) saved = { code: fromUrl, player: saved && saved.player };
      if (saved && saved.code) { this.screen = 'joining'; this.game = saved; this.join(saved.code, saved.player, saved.pc); }
      else this.screen = 'lobby';
      setInterval(function () { if (self.game && self.game.pc && self.mode === 'player') Live.beat(self.game.pc); self.refresh(); }, 30000);
    }
    this.build();
  }
  Shell.prototype.saveGame = function () { store('m1.game.' + this.mode, this.game ? JSON.stringify(this.game) : ''); };
  Shell.prototype.join = function (code, player, pc) {
    var self = this; code = normCode(code);
    return Live.findGame(code).then(function (g) {
      if (!g) throw new Error('игра ' + showCode(code) + ' не найдена');
      var series = self.data.series.filter(function (x) { return x.id === g.campaign; })[0] || null;
      var want = series ? series.missions[series.missions.length - 1] : g.campaign;
      var ci = -1; self.data.campaigns.forEach(function (c, i) { if (c.id === want) ci = i; });
      if (ci < 0) throw new Error('кампания этой игры ещё не опубликована в портале');
      var saved = self.game && self.game.code === code ? self.game.mission : null;
      if (series && saved && series.missions.indexOf(saved) >= 0) self.data.campaigns.forEach(function (c, i) { if (c.id === saved) ci = i; });
      self.ci = ci; self.viewer = null; self.series = series;
      self.game = { code: code, name: g.name || '', campaign: g.campaign, player: player || '', pc: pc || null, mission: series ? self.campaign().id : null };
      Live.room = code; Live.connect(g.campaign);
      self.saveGame();
      self.screen = self.mode === 'warden' || pc ? 'play' : 'seat';
      try { var u = new URL(location.href); u.searchParams.set('game', code); u.searchParams.delete('pc'); history.replaceState(null, '', u); } catch (_) {}
      self.build();
    }).catch(function (e) {
      self.screen = 'lobby'; self.lobbyMsg = String(e.message || e); self.build();
    });
  };
  Shell.prototype.take = function (pc) {
    var self = this;
    Live.sit(pc, { player: this.game.player || '', device: deviceId() }).then(function () {
      self.game.pc = pc; self.saveGame(); self.screen = 'play'; self.build();
    }).catch(function (e) {
      self.seatMsg = 'Не удалось занять место: ' + e.message; self.screen = 'seat'; self.build();
    });
  };
  Shell.prototype.leave = function () {
    if (this.game && this.game.pc && this.mode === 'player') {
      var s = Live.seat(this.game.pc); if (s && s.device === deviceId()) Live.stand(this.game.pc);
    }
    this.game = null; this.series = null; this.saveGame(); Live.disconnect(); Live.room = null;
    try { var u = new URL(location.href); u.searchParams.delete('game'); history.replaceState(null, '', u); } catch (_) {}
    this.screen = 'lobby'; this.viewer = null; this.build();
  };

  // ---------- lobby: join a game by its code, or start a new one ----------
  Shell.prototype.lobby = function (app) {
    var self = this;
    app.appendChild(h('header', { class: 'top' }, [h('div', {}, [h('h1', { text: (this.mode === 'warden' ? 'ВЕДУЩИЙ' : 'КОММ') + ' · M1' }),
      h('div', { class: 'tag', style: 'font-size:10px', text: 'игра онлайн' })])]));
    var main = h('main', { class: 'main' }); app.appendChild(main);
    var pane = h('div', { class: 'pane lobby' }); main.appendChild(pane);
    var msg = h('p', { class: 'tag', role: 'status', style: 'color:#FF8A5E', text: this.lobbyMsg || '' });
    this.lobbyMsg = '';
    var code = h('input', { class: 'field code', inputmode: 'text', autocomplete: 'off', autocapitalize: 'characters', maxlength: '9', placeholder: 'КОД ИГРЫ', 'aria-label': 'Код игры' });
    var name = h('input', { class: 'field', maxlength: '24', placeholder: 'Ваше имя', 'aria-label': 'Ваше имя' });
    name.value = store('m1.player') || '';
    function go() {
      if (normCode(code.value).length < 4) { msg.textContent = 'Введите код игры — его даёт тот, кто её создал.'; return; }
      if (self.mode !== 'warden' && !name.value.trim()) { msg.textContent = 'Как вас зовут? Это увидят остальные.'; return; }
      store('m1.player', name.value.trim()); msg.textContent = 'Подключение…';
      self.join(code.value, name.value.trim());
    }
    [code, name].forEach(function (el) { el.addEventListener('keydown', function (e) { if (e.key === 'Enter') { e.preventDefault(); go(); } }); });
    var joinCard = h('div', { class: 'card' }, [h('h2', { text: 'Присоединиться к игре' }), code]);
    if (this.mode !== 'warden') joinCard.appendChild(name);
    joinCard.appendChild(h('button', { type: 'button', class: 'act big', text: 'ПРИСОЕДИНИТЬСЯ', onclick: go }));
    joinCard.appendChild(msg);
    pane.appendChild(joinCard);

    // What a new game can play: each campaign (series of missions), campaigns outside any series, or a blank new campaign.
    var inSeries = {}; this.data.series.forEach(function (x) { x.missions.forEach(function (m) { inSeries[m] = 1; }); });
    var real = this.data.series.map(function (x) { return { id: x.id, name: x.name + ' (миссии: ' + x.missions.length + ')' }; })
      .concat(this.data.campaigns.filter(function (c) { return !c.blank && !c.demo && !inSeries[c.id] && Object.keys(c.maps).length; })
        .map(function (c) { return { id: c.id, name: c.name }; }))
      .concat([{ id: NEW_CAMPAIGN, name: '+ Новая кампания (персонажей создают игроки)' }]);
    if (real.length) {
      var sel = h('select', { class: 'field', 'aria-label': 'Кампания' });
      real.forEach(function (c) { sel.appendChild(h('option', { value: c.id, text: c.name })); });
      var made = h('p', { class: 'tag', role: 'status' });
      pane.appendChild(h('div', { class: 'card' }, [h('h2', { text: 'Новая игра' }),
        h('p', { text: 'Создайте игру и отправьте код остальным игрокам.' }), sel,
        h('button', { type: 'button', class: 'act', text: '+ СОЗДАТЬ ИГРУ', onclick: function () {
          if (self.mode !== 'warden' && !name.value.trim()) { msg.textContent = 'Сначала впишите своё имя выше.'; name.focus(); return; }
          made.textContent = 'Создаю…';
          var c = real.filter(function (x) { return x.id === sel.value; })[0];
          Live.createGame(c.id, c.id === NEW_CAMPAIGN ? 'Новая кампания' : c.name).then(function (k) {
            code.value = showCode(k); store('m1.player', name.value.trim());
            made.textContent = 'Код игры: ' + showCode(k) + ' — отправьте его игрокам.';
            self.join(k, name.value.trim());
          }).catch(function (e) { made.textContent = String(e.message || e); });
        } }), made]));
    }
    pane.appendChild(h('button', { type: 'button', class: 'chip', text: 'открыть без игры (только смотреть)',
      onclick: function () { self.screen = 'offline'; self.build(); } }));
    var built = document.getElementById('app').getAttribute('data-build');
    if (built) pane.appendChild(h('p', { class: 'tag', style: 'opacity:.6', text: 'версия портала: ' + built + ' UTC' }));
  };

  // ---------- seat: pick your character in the joined game ----------
  Shell.prototype.seatPicker = function (app) {
    var self = this, c = this.campaign(), mine = deviceId();
    app.appendChild(h('header', { class: 'top' }, [h('div', {}, [h('h1', { text: 'ИГРА ' + showCode(this.game.code) }),
      h('div', { class: 'tag', style: 'font-size:10px', text: c.name + (Live.on ? ' · ● связь' : ' · ○ подключение…') })])]));
    var main = h('main', { class: 'main' }); app.appendChild(main);
    var pane = h('div', { class: 'pane lobby' }); main.appendChild(pane);
    var nameBox = null, warn = h('p', { class: 'tag', role: 'status', style: 'color:#FF8A5E' });
    if (!this.game.player) {
      nameBox = h('input', { class: 'field', maxlength: '24', placeholder: 'Ваше имя', 'aria-label': 'Ваше имя' });
      nameBox.value = store('m1.player') || '';
      nameBox.addEventListener('input', function () { store('m1.player', nameBox.value); });
      pane.appendChild(h('div', { class: 'card' }, [h('h2', { text: 'Как вас зовут?' }), nameBox, warn]));
    }
    function takeIt(id) {
      if (nameBox) {
        var n = nameBox.value.trim();
        if (!n) { warn.textContent = 'Впишите имя — его увидят остальные.'; nameBox.focus(); return; }
        self.game.player = n; store('m1.player', n);
      }
      self.take(id);
    }
    if (this.seatMsg) { pane.appendChild(h('p', { class: 'card', role: 'alert', style: 'color:#FF8A5E', text: this.seatMsg })); this.seatMsg = ''; }
    pane.appendChild(h('h2', { text: 'Выберите своего персонажа' }));
    var chars = this.characters();
    if (!chars.length) pane.appendChild(h('p', { text: 'В этой кампании ещё нет персонажей — создайте своего.' }));
    chars.forEach(function (x) {
      var s = Live.seat(x.id), sheet = x.sheet || {}, taken = s && s.device !== mine, isMine = s && s.device === mine;
      var status = !s ? 'свободен' : isMine ? 'ваш' : 'играет ' + (s.player || 'кто-то') + (online(s) ? ' · ● в игре' : ' · ○ был ' + ago(s.t));
      var card = h('div', { class: 'card seat' + (taken ? ' taken' : '') }, [
        h('div', { class: 'row' }, [h('h2', { text: x.name || x.id }), h('span', { class: 'tag', text: status })]),
        sheet['class'] ? h('p', { class: 'tag', text: String(sheet['class']) + (sheet.rank ? ' · ' + sheet.rank : '') }) : null
      ].filter(Boolean));
      if (!taken) card.appendChild(h('button', { type: 'button', class: 'act', text: isMine ? '▶ ПРОДОЛЖИТЬ' : '▶ ИГРАТЬ ЗА ' + String(x.name || x.id).toUpperCase(), onclick: function () { takeIt(x.id); } }));
      else card.appendChild(h('button', { type: 'button', class: 'chip', text: 'это я, с другого устройства', onclick: function () {
        if (window.confirm('Занять место ' + (s.player || '') + '? Делайте так, только если это ваш персонаж.')) takeIt(x.id);
      } }));
      pane.appendChild(card);
    });
    if (this.mode === 'player') pane.appendChild(h('button', { type: 'button', class: 'act big', text: '+ СОЗДАТЬ НОВОГО ПЕРСОНАЖА', onclick: function () {
      if (nameBox) { var n = nameBox.value.trim(); if (!n) { warn.textContent = 'Сначала впишите своё имя.'; nameBox.focus(); return; } self.game.player = n; store('m1.player', n); self.saveGame(); }
      self.screen = 'create'; self.build(); window.scrollTo(0, 0);
    } }));
    pane.appendChild(h('button', { type: 'button', class: 'chip', text: '← другая игра', onclick: function () { self.leave(); } }));
  };

  // Who is in the game: one compact line under the header.
  Shell.prototype.roster = function () {
    var self = this, c = this.campaign();
    var line = h('div', { class: 'roster', role: 'status', 'aria-live': 'polite' }, [h('span', { class: 'tag', text: 'ИГРА ' + showCode(this.game.code) })]);
    this.characters().forEach(function (x) {
      var s = Live.seat(x.id); if (!s) return;
      var me = self.game.pc === x.id;
      line.appendChild(h('span', { class: 'who' + (online(s) ? ' on' : '') + (me ? ' me' : ''),
        title: online(s) ? 'в игре' : 'был ' + ago(s.t),
        text: (online(s) ? '● ' : '○ ') + (x.name || x.id) + (s.player ? ' (' + s.player + ')' : '') }));
    });
    var free = this.characters().filter(function (x) { return !Live.seat(x.id); }).length;
    if (free) line.appendChild(h('span', { class: 'tag', text: 'свободно: ' + free }));
    line.appendChild(h('button', { type: 'button', class: 'chip', text: 'выйти', onclick: function () {
      if (window.confirm('Выйти из игры ' + showCode(self.game.code) + '? Ваш персонаж освободится.')) self.leave(); } }));
    return line;
  };
  Shell.prototype.campaign = function () { return this.data.campaigns[this.ci]; };
  Shell.prototype.characters = function () {
    var c = this.campaign(); if (!c) return [];
    var list = (c.characters || []).length ? c.characters.slice() : (c.character && c.character.name ? [c.character] : []);
    if (Live.room) {
      var ids = list.map(function (x) { return x.id; });
      Object.keys(Live.newchars || {}).forEach(function (k) {
        var x = Live.newchars[k]; if (!x || !x.name || ids.indexOf(x.name) >= 0) return;
        list.push({ id: x.name, name: x.name, 'class': x['class'] || '', sheet: x.sheet || null, fresh: true, look: x.look, bond: x.bond, by: x.by });
      });
    }
    return list;
  };
  function store(k, v) { try { if (v === undefined) return localStorage.getItem(k); localStorage.setItem(k, v); } catch (_) { return null; } }
  Shell.prototype.meId = function () {
    if (this.game && this.game.pc && this.mode === 'player') return this.game.pc;
    var c = this.campaign(), chars = this.characters(), ids = chars.map(function (x) { return x.id; });
    var want = this.pick[c.id];
    if (!want) { try { want = new URLSearchParams(location.search).get('pc'); } catch (_) {} }
    if (!want || ids.indexOf(want) < 0) want = store('m1.pc.' + this.mode);
    if (!want || ids.indexOf(want) < 0) want = ids[0];
    return want || null;
  };
  Shell.prototype.choose = function (id) {
    this.pick[this.campaign().id] = id;
    store('m1.pc.' + this.mode, id);
    try { var u = new URL(location.href); u.searchParams.set('pc', id); history.replaceState(null, '', u); } catch (_) {}
    this.viewer = null;
    this.build();
  };
  // The campaign as one player sees it: their sheet, their fog of war, live positions on top.
  Shell.prototype.view = function () {
    var c = this.campaign(); if (!c) return null;
    var id = this.meId(), me = this.characters().filter(function (x) { return x.id === id; })[0] || c.character || {};
    var live = false;
    var party = (c.party || []).map(function (p) {
      var lp = Live.room && Live.livePos(p.id);
      if (lp && lp.map) { live = true; return Object.assign({}, p, { map: lp.map, node: lp.node, live: true }); }
      return p;
    });
    return Object.assign({}, c, { character: me, meId: me.id || null, maps: me.maps || c.maps, party: party, live: live });
  };
  // A dot on the «Стол» tab when something new was said while you were elsewhere.
  Shell.prototype.badge = function () {
    var keys = Object.keys(Live.table || {}).sort(), last = keys[keys.length - 1] || '';
    if (this.tab === 'table') this.seenTable = last;
    if (this.seenTable === undefined) this.seenTable = last;
    if (this.tableTab) this.tableTab.classList.toggle('news', last > (this.seenTable || ''));
  };
  Shell.prototype.refresh = function () {
    if (this.screen === 'seat') {
      var typing = document.activeElement && document.activeElement.tagName === 'INPUT';
      if (!typing) this.build();
      return;
    }
    if (this.screen === 'lobby' || this.screen === 'joining' || this.screen === 'create') return;
    if (this.game && this.game.pc && this.mode === 'player' && Live.stateLoaded) {
      var pcId = this.game.pc;
      if (!this.characters().some(function (x) { return x.id === pcId; })) {
        this.game.pc = null; this.saveGame(); this.seatMsg = 'Вашего персонажа нет в этой игре — выберите или создайте заново.';
        this.screen = 'seat'; this.build(); return;
      }
    }
    if (this.rosterEl) { var r = this.roster(); this.rosterEl.replaceWith(r); this.rosterEl = r; }
    var v = this.view(); if (!v) return;
    if (this.status) this.status.textContent = Live.on ? ' · ● связь' : ' · ○ нет связи' + (Live.lastError ? ': ' + Live.lastError : '');
    if (this.tab === 'map' && this.viewer) { this.viewer.c = v; this.viewer.render(); }
    else if (this.tab === 'dice' && this.pane) { var p = dicePane(v); this.pane.replaceWith(p); this.pane = p; }
    else if (this.tab === 'table' && this.pane && this.pane.updateFeed) this.pane.updateFeed();
    this.badge();
  };
  Shell.prototype.build = function () {
    var self = this, app = this.app;
    clear(app);
    this.rosterEl = null; this.tableTab = null; this.status = null;
    if (this.mode === 'warden') app.appendChild(h('div', { class: 'warden-band', text: 'РЕЖИМ ВЕДУЩЕГО · ВСЯ КАРТА И СЕКРЕТЫ' }));
    if (this.screen === 'joining') { app.appendChild(h('p', { class: 'boot', text: 'ПОДКЛЮЧЕНИЕ К ИГРЕ…' })); return; }
    if (this.screen === 'lobby') { this.lobby(app); return; }
    if (this.screen === 'seat') { this.seatPicker(app); return; }
    if (this.screen === 'create') { this.creator(app); return; }
    var c = this.view();
    if (c && this.game) Live.connect(this.game.campaign || c.id);
    var sel = null;
    if (this.game && this.series && this.series.missions.length > 1) {
      // Inside a campaign game: switch between its missions; seats, table and rolls stay the same.
      sel = h('select', { 'aria-label': 'Миссия', onchange: function (e) {
        var id = e.target.value; self.data.campaigns.forEach(function (x, i) { if (x.id === id) self.ci = i; });
        self.game.mission = id; self.saveGame(); self.viewer = null; self.build();
      } });
      this.series.missions.slice().reverse().forEach(function (id) {
        var x = self.data.campaigns.filter(function (y) { return y.id === id; })[0]; if (!x) return;
        var o = h('option', { value: id, text: x.name }); if (x.id === c.id) o.selected = true; sel.appendChild(o);
      });
    } else if (this.data.campaigns.length > 1 && !this.game) {
      sel = h('select', { 'aria-label': 'Кампания', onchange: function (e) { self.ci = +e.target.value; self.viewer = null; self.build(); } });
      this.data.campaigns.forEach(function (x, i) { if (x.blank) return; var o = h('option', { value: String(i), text: x.name }); if (i === self.ci) o.selected = true; sel.appendChild(o); });
    }
    var who = c && c.character && c.character.name ? c.character.name : 'M1';
    this.status = Live.room ? h('span', { text: Live.on ? ' · ● связь' : ' · ○ нет связи' }) : null;
    app.appendChild(h('header', { class: 'top' }, [
      h('div', {}, [h('h1', { text: (this.mode === 'warden' ? 'ВЕДУЩИЙ' : 'КОММ') + ' · ' + who.toUpperCase() }),
        h('div', { class: 'tag', style: 'font-size:10px' }, [c ? c.name + (c.afterSession ? ' · после сессии ' + c.afterSession : '') : '', this.status])]),
      sel
    ]));
    if (this.game) { this.rosterEl = this.roster(); app.appendChild(this.rosterEl); }
    else if (Live.cfg) app.appendChild(h('div', { class: 'roster' }, [h('span', { class: 'tag', text: 'без игры · только просмотр' }),
      h('button', { type: 'button', class: 'chip', text: 'войти в игру', onclick: function () { self.screen = 'lobby'; self.build(); } })]));
    var chars = this.characters();
    if (chars.length > 1 && !(this.game && this.mode === 'player')) {
      var pcs = h('div', { class: 'chips pcs', role: 'group', 'aria-label': this.mode === 'warden' ? 'Смотреть глазами персонажа' : 'Ваш персонаж' },
        [h('span', { class: 'tag', text: this.mode === 'warden' ? 'Глазами:' : 'Я —' })]);
      chars.forEach(function (x) {
        pcs.appendChild(h('button', { type: 'button', class: 'chip', 'aria-pressed': x.id === c.meId ? 'true' : 'false',
          text: x.name + (x.maps ? ' ◐' : ''), title: x.maps ? 'своё знание карты' : null, onclick: function () { self.choose(x.id); } }));
      });
      app.appendChild(pcs);
    }
    var main = h('main', { class: 'main' + (this.tab === 'map' ? ' maptab' : '') });
    app.appendChild(main);
    if (!c) { main.appendChild(h('p', { class: 'boot', text: 'Ведущий ещё ничего не опубликовал.' })); return; }
    this.pane = null;
    if (this.tab === 'map') {
      var vkey = c.id + '|' + c.meId;
      if (!this.viewer || this.viewer.key !== vkey) { this.viewer = new MapViewer(c, this.mode); this.viewer.key = vkey; }
      else { this.viewer.c = c; this.viewer.render(); }
      main.appendChild(this.viewer.root);
      main.appendChild(this.viewer.side);
      requestAnimationFrame(function () { self.viewer.center(); });
    } else if (this.tab === 'char') main.appendChild(characterPane(c));
    else if (this.tab === 'dice') { this.pane = dicePane(c); main.appendChild(this.pane); }
    else if (this.tab === 'table') { this.pane = tablePane(c); main.appendChild(this.pane); }
    else main.appendChild(gearPane(c));
    var tabs = [['map', '⌖', 'Карта'], ['table', '☰', 'Стол'], ['char', '♥', 'Персонаж'], ['dice', '⚄', 'Кубики'], ['gear', '▤', 'Вещи']];
    if (!Live.cfg || !this.game) tabs.splice(1, 1);
    var nav = h('nav', { class: 'tabs', 'aria-label': 'Разделы' });
    tabs.forEach(function (t) {
      var b = h('button', { type: 'button', 'aria-pressed': self.tab === t[0] ? 'true' : 'false', onclick: function () { self.tab = t[0]; self.build(); } },
        [h('span', { class: 'ico', 'aria-hidden': 'true', text: t[1] }), h('span', { text: t[2] })]);
      if (t[0] === 'table') self.tableTab = b;
      nav.appendChild(b);
    });
    app.appendChild(nav);
    this.badge();
  };

  // ---------- data loading ----------
  function getJSON(path) {
    return fetch(BASE + path + '?t=' + Date.now(), { cache: 'no-store' }).then(function (r) {
      if (!r.ok) throw new Error(r.status + ' ' + path);
      return r.json();
    });
  }
  function b64(s) { var bin = atob(s), out = new Uint8Array(bin.length); for (var i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i); return out; }
  function decrypt(blob, password) {
    var enc = new TextEncoder();
    return crypto.subtle.importKey('raw', enc.encode(password), 'PBKDF2', false, ['deriveKey']).then(function (base) {
      return crypto.subtle.deriveKey({ name: 'PBKDF2', salt: b64(blob.salt), iterations: blob.iterations, hash: 'SHA-256' },
        base, { name: 'AES-GCM', length: 256 }, false, ['decrypt']);
    }).then(function (key) {
      return crypto.subtle.decrypt({ name: 'AES-GCM', iv: b64(blob.iv) }, key, b64(blob.data));
    }).then(function (buf) { return JSON.parse(new TextDecoder().decode(buf)); });
  }

  function loadLive() {
    return getJSON('data/live.json').then(function (cfg) { if (cfg && cfg.db) Live.cfg = cfg; }).catch(function () {});
  }

  window.M1 = {
    startPlayer: function () {
      Promise.all([getJSON('data/player.json'), loadLive()]).then(function (r) { new Shell(r[0], 'player'); })
        .catch(function (e) { var app = document.getElementById('app'); clear(app); app.appendChild(h('p', { class: 'boot', text: 'Не удалось загрузить данные: ' + e.message })); });
    },
    startWarden: function () {
      var form = document.getElementById('gate'), msg = document.getElementById('gate-msg');
      form.addEventListener('submit', function (e) {
        e.preventDefault();
        var key = document.getElementById('key').value;
        msg.textContent = 'РАСШИФРОВКА…';
        getJSON('data/warden.enc.json').then(function (blob) { return decrypt(blob, key); })
          .then(function (data) { return loadLive().then(function () { new Shell(data, 'warden'); }); })
          .catch(function (err) { msg.textContent = /404/.test(String(err && err.message)) ? 'Данные ведущего ещё не опубликованы.' : 'Неверный ключ.'; });
      });
    }
  };
})();
