/* =====================================================================
   HERO CLASH — 실시간 1:1 온라인 대전 (online.js)
   - Supabase Realtime Broadcast & Presence (isolated hc_* channels only)
     · hc_presence     : lobby live online count
     · hc_queue_v1     : quick match queue (presence + q_offer broadcast)
     · hc_room_{CODE}  : friend room / matched room (presence + broadcast)
   - Primary transport: @supabase/supabase-js v2 (jsDelivr CDN)
   - Fallback transport: tiny raw Phoenix-channels WebSocket client
   - Host is authoritative: host runs the battle simulation and streams
     snapshots (~11 Hz) to the guest; guest sends deploy requests.
   - Both players always play from the bottom (blue, side 0); host side 1
     is mirrored vertically (x' = 18 - x, y' = 32 - y).
   ===================================================================== */
(function () {
  'use strict';
  if (window.HCOnline) return;

  var SB_URL = 'https://vldrkgimusphjtegamzt.supabase.co';
  var SB_KEY = 'sb_publishable_8ONhWd_DseCzG-69HC11nA_q4pBaIaX';
  var CDN_URL = 'https://cdn.jsdelivr.net/npm/@supabase/supabase-js@2.45.4/dist/umd/supabase.js';
  var LOBY_CH = 'hc_presence';
  var QUEUE_CH = 'hc_queue_v1';
  var ROOM_PREFIX = 'hc_room_';
  var CODE_AB = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  var EMOTES = ['👍', '😂', '🔥', '😭'];
  var NICK_KEY = 'hc_nick_v1';
  var ANON_KEY = 'hc_anon_v1';
  var CID_KEY = 'hc_cid_v1';
  /* Persistent visit counter: ON, silent-only (v2.3). The SQL (work/supabase_hero_clash_visits.sql:
     schema hero_clash / table hero_clash.hc_visits / rpc public.hc_visit_hit) is applied
     on the Supabase project, so every lobby visit is still counted in the background, but the
     number is NEVER shown to players (private — reported only in the owner's morning brief).
     ?visits=1 no longer shows anything either. */
  var VISITS_RPC = true;

  var O = {
    ready: false, mode: '', client: null, raw: null,
    cid: '', nick: '',
    lobbyCh: null, queueCh: null, roomCh: null,
    onlineCount: 0,
    quick: { waiting: false, since: 0, iv: 0, uiIv: 0, offerTo: '', offerCode: '', offerAt: 0 },
    room: { code: '', role: '', hostId: '', hostNick: '', guestId: '', guestNick: '', hostDeck: null, guestDeck: null, started: false, joinedAt: 0, forId: '', startTo: 0, startResendIv: 0, startCfg: null, waitTo: 0, hostMissingAt: 0 },
    battle: { role: '', active: false, oppId: '', oppNick: '', seq: 0, lastSnap: null, lastSnapAt: 0, pushIv: 0, watchIv: 0, overSent: false, endedLocal: false, lastDeployAt: 0, oppGoneAt: 0 },
    count: { active: false, token: null, t: 0 },
    emotes: [], lastEmote: null, lastEmoteOut: null,
    visits: null, log: []
  };

  function byId(id) { return document.getElementById(id); }
  function log(s) { O.log.push(String(s)); if (O.log.length > 80) O.log.shift(); }
  function nowMs() { return Date.now(); }
  function fmtNum(n) { try { return Number(n || 0).toLocaleString('ko-KR'); } catch (e) { return String(n || 0); } }
  function rawNick(s) {
    /* strips forbidden chars, trims, caps at 12 chars — returns '' when empty (NO '플레이어' substitute) */
    return String(s == null ? '' : s).replace(/[<>"'`\\]/g, '').trim().slice(0, 12);
  }
  function cleanNick(s) {
    return rawNick(s) || '플레이어';
  }
  function randId(n) {
    var s = '';
    for (var i = 0; i < n; i++) s += CODE_AB.charAt(Math.floor(Math.random() * CODE_AB.length));
    return s.toLowerCase();
  }
  function makeCode() {
    var s = '';
    for (var i = 0; i < 4; i++) s += CODE_AB.charAt(Math.floor(Math.random() * CODE_AB.length));
    return s;
  }
  function loadLS(k, d) { try { var v = localStorage.getItem(k); return v == null ? d : v; } catch (e) { return d; } }
  function saveLS(k, v) { try { localStorage.setItem(k, v); } catch (e) {} }

  /* =====================================================================
     RAW PHOENIX-CHANNELS FALLBACK (same API surface as supabase-js channel)
     ===================================================================== */
  function normalizePresence(map) {
    var out = {};
    Object.keys(map || {}).forEach(function (k) {
      var v = map[k];
      var metas = v && v.metas ? v.metas : (Array.isArray(v) ? v : []);
      if (metas && metas.length) out[k] = metas.slice();
    });
    return out;
  }
  function RawRealtime() {
    this.url = SB_URL.replace(/^http/, 'ws') + '/realtime/v1/websocket?apikey=' + encodeURIComponent(SB_KEY) + '&vsn=1.0.0';
    this.ws = null; this.channels = {}; this.ref = 0; this.connected = false; this.queue = []; this.closed = false;
    this._connect();
  }
  RawRealtime.prototype._connect = function () {
    var self = this;
    if (self.closed) return;
    try { self.ws = new WebSocket(self.url); } catch (e) { setTimeout(function () { self._connect(); }, 2000); return; }
    self.ws.onopen = function () {
      self.connected = true;
      var q = self.queue; self.queue = [];
      q.forEach(function (m) { self._rawSend(m); });
      Object.keys(self.channels).forEach(function (t) { var c = self.channels[t]; if (c.joined) { c.joined = false; c._join(); } });
    };
    self.ws.onmessage = function (ev) {
      var m; try { m = JSON.parse(ev.data); } catch (e) { return; }
      var ch = self.channels[m.topic]; if (ch) ch._onMsg(m);
    };
    self.ws.onclose = function () { self.connected = false; if (!self.closed) setTimeout(function () { if (Object.keys(self.channels).length || !self.closed) self._connect(); }, 1500); };
    self.ws.onerror = function () {};
  };
  RawRealtime.prototype._rawSend = function (m) {
    try { if (this.ws && this.ws.readyState === 1) { this.ws.send(JSON.stringify(m)); return true; } } catch (e) {}
    this.queue.push(m); return false;
  };
  RawRealtime.prototype.channel = function (name, opts) { return new RawChannel(this, name, opts); };

  function RawChannel(rt, name, opts) {
    this.rt = rt; this.name = name; this.topic = 'realtime:' + name;
    this.key = (opts && opts.config && opts.config.presence && opts.config.presence.key) || ('c' + randId(8));
    this.bh = {}; this.ph = { sync: [], join: [], leave: [] };
    this.subCb = null; this.joined = false; this.joinRef = ''; this.state = {}; this.myMeta = null;
    rt.channels[this.topic] = this;
  }
  RawChannel.prototype.on = function (type, filter, cb) {
    if (type === 'broadcast') { (this.bh[filter.event] = this.bh[filter.event] || []).push(cb); }
    else if (type === 'presence') { (this.ph[filter.event] = this.ph[filter.event] || []).push(cb); }
    return this;
  };
  RawChannel.prototype.subscribe = function (cb) { this.subCb = cb; this._join(); return this; };
  RawChannel.prototype._join = function () {
    this.joinRef = 'j' + (++this.rt.ref);
    this.rt._rawSend({ topic: this.topic, event: 'phx_join', payload: { config: { broadcast: { ack: false, self: false }, presence: { key: this.key }, private: false }, access_token: null }, ref: this.joinRef, join_ref: this.joinRef });
  };
  RawChannel.prototype._onMsg = function (m) {
    var self = this;
    if (m.event === 'phx_reply' && m.ref === this.joinRef) {
      this.joined = true;
      if (this.subCb) { try { this.subCb('SUBSCRIBED'); } catch (e) {} }
      if (this.myMeta) this.track(this.myMeta);
      return;
    }
    if (m.event === 'presence_state') { this.state = normalizePresence(m.payload || {}); this._fire('sync', {}); return; }
    if (m.event === 'presence_diff') {
      var j = (m.payload && m.payload.joins) || {}, l = (m.payload && m.payload.leaves) || {};
      Object.keys(j).forEach(function (k) {
        var metas = (j[k] && j[k].metas) || [];
        var cur = (self.state[k] || []).filter(function (a) { return a._self; });
        self.state[k] = cur.concat(metas);
        self._fire('join', { key: k, newPresences: metas });
      });
      Object.keys(l).forEach(function (k) {
        var metas = (l[k] && l[k].metas) || [];
        var cur = (self.state[k] || []).filter(function (a) { return a._self || !metas.some(function (b) { return b.phx_ref === a.phx_ref; }); });
        if (cur.length) self.state[k] = cur; else delete self.state[k];
        self._fire('leave', { key: k, leftPresences: metas });
      });
      self._fire('sync', {});
      return;
    }
    if (m.event === 'broadcast') {
      var p = m.payload || {};
      (this.bh[p.event] || []).forEach(function (cb) { try { cb({ event: p.event, payload: p.payload }); } catch (e) {} });
    }
  };
  RawChannel.prototype._fire = function (ev, data) {
    (this.ph[ev] || []).forEach(function (cb) { try { cb(data); } catch (e) {} });
  };
  RawChannel.prototype.track = function (payload) {
    this.myMeta = payload;
    this.rt._rawSend({ topic: this.topic, event: 'presence', payload: { type: 'presence', event: 'track', payload: payload }, ref: 't' + (++this.rt.ref), join_ref: this.joinRef });
    var cur = (this.state[this.key] || []).filter(function (a) { return !a._self; });
    cur.push(Object.assign({}, payload, { _self: true, phx_ref: 'self-' + this.key }));
    this.state[this.key] = cur;
    var self = this;
    setTimeout(function () { self._fire('sync', {}); }, 20);
    return Promise.resolve('ok');
  };
  RawChannel.prototype.untrack = function () {
    this.rt._rawSend({ topic: this.topic, event: 'presence', payload: { type: 'presence', event: 'untrack', payload: {} }, ref: 'u' + (++this.rt.ref), join_ref: this.joinRef });
    delete this.state[this.key]; this.myMeta = null;
    return Promise.resolve('ok');
  };
  RawChannel.prototype.send = function (msg) {
    if (!msg || msg.type !== 'broadcast') return Promise.resolve('error');
    this.rt._rawSend({ topic: this.topic, event: 'broadcast', payload: { type: 'broadcast', event: msg.event, payload: msg.payload }, ref: 'b' + (++this.rt.ref), join_ref: this.joinRef });
    return Promise.resolve('ok');
  };
  RawChannel.prototype.presenceState = function () { return this.state; };
  RawChannel.prototype.unsubscribe = function () { this.joined = false; delete this.rt.channels[this.topic]; return Promise.resolve('ok'); };

  /* =====================================================================
     TRANSPORT
     ===================================================================== */
  function loadScript(src, timeoutMs) {
    return new Promise(function (resolve) {
      var done = false;
      function fin(ok) { if (!done) { done = true; resolve(ok); } }
      var s = document.createElement('script');
      s.src = src; s.async = true;
      s.onload = function () { fin(!!(window.supabase && window.supabase.createClient)); };
      s.onerror = function () { fin(false); };
      try { document.head.appendChild(s); } catch (e) { fin(false); return; }
      setTimeout(function () { fin(!!(window.supabase && window.supabase.createClient)); }, timeoutMs || 6000);
    });
  }
  function makeChannel(name, key) {
    if (O.mode === 'supabase') {
      return O.client.channel(name, { config: { broadcast: { self: false }, presence: { key: key || O.cid } } });
    }
    return new RawChannel(O.raw, name, { config: { presence: { key: key || O.cid } } });
  }
  function presPlayers(ch) {
    var st = (ch && ch.presenceState) ? ch.presenceState() : {};
    var out = {};
    Object.keys(st || {}).forEach(function (k) {
      var metas = st[k] || [];
      if (!metas || !metas.length) return;
      var m = metas[metas.length - 1] || {};
      out[k] = { key: k, id: m.id || k, nick: m.nick || '플레이어', host: !!m.host, deck: m.deck || null, want: m.want !== false, forId: m.forId || '' };
    });
    return out;
  }

  /* =====================================================================
     BOOT / LOBBY PRESENCE
     ===================================================================== */
  function getCid() {
    var v = '';
    try { v = sessionStorage.getItem(CID_KEY) || ''; } catch (e) {}
    if (!v || v.length < 4) { v = 'p' + randId(7); try { sessionStorage.setItem(CID_KEY, v); } catch (e) {} }
    return v;
  }
  function getNick() {
    /* Read-only: an empty nickname stays empty in storage (never force-save '플레이어').
       Only in-memory O.nick falls back to '플레이어' for network presence. */
    var saved = rawNick(loadLS(NICK_KEY, ''));
    if (!saved || saved === '플레이어') {
      /* older builds force-saved the placeholder — clear that stale value */
      try { if (localStorage.getItem(NICK_KEY) === '플레이어') localStorage.removeItem(NICK_KEY); } catch (e) {}
      return '플레이어';
    }
    return saved;
  }

  function connectOnline() {
    loadScript(CDN_URL, 6000).then(function (ok) {
      if (ok) {
        try {
          O.client = window.supabase.createClient(SB_URL, SB_KEY, { realtime: { params: { eventsPerSecond: 30 } } });
          O.mode = 'supabase';
        } catch (e) { O.mode = ''; }
      }
      if (O.mode !== 'supabase') {
        try { O.raw = new RawRealtime(); O.mode = 'raw'; } catch (e) { O.mode = 'offline'; }
      }
      log('transport:' + O.mode);
      if (O.mode === 'offline') { renderPanel(); return; }
      joinLobbyChannel();
      fetchVisits();
    });
  }

  function joinLobbyChannel() {
    var ch = makeChannel(LOBY_CH);
    O.lobbyCh = ch;
    function sync() { updateOnlineCount(); }
    ch.on('presence', { event: 'sync' }, sync);
    ch.on('presence', { event: 'join' }, sync);
    ch.on('presence', { event: 'leave' }, sync);
    ch.subscribe(function (status) {
      log('lobby:' + status);
      if (status === 'SUBSCRIBED') {
        O.ready = true;
        try { ch.track({ id: O.cid, nick: O.nick, at: nowMs() }); } catch (e) {}
        updateOnlineCount();
        renderPanel();
        maybeAutoJoinFromUrl();
      } else if (status === 'CHANNEL_ERROR' || status === 'TIMED_OUT' || status === 'CLOSED') {
        O.ready = false;
        renderPanel();
      }
    });
    setInterval(function () {
      if (O.ready && O.lobbyCh) { try { O.lobbyCh.track({ id: O.cid, nick: O.nick, at: nowMs() }); } catch (e) {} }
    }, 20000);
    if (!O._countIv) O._countIv = setInterval(function () { if (O.lobbyCh) updateOnlineCount(); }, 1200);
  }

  function updateOnlineCount() {
    /* The lobby counter badge lives on the lobby screen — while a battle is on screen it is
       hidden, so skip the presence scan + DOM write completely (was every 1.2 s during battle) */
    if (typeof G !== 'undefined' && G && G.screen === 'battle') return;
    var players = presPlayers(O.lobbyCh);
    var n = Object.keys(players).length;
    if (n < 1) n = 1;
    O.onlineCount = n;
    var el = byId('hcOnlineNum');
    if (el && el.textContent !== String(n)) el.textContent = String(n);
  }

  function hideVisits() {
    var v = byId('hcVisits');
    if (v && !v.hidden) v.hidden = true;
    var vt = byId('hcVisitsText');
    if (vt && vt.textContent) vt.textContent = '';
  }

  function fetchVisits() {
    var enabled = VISITS_RPC;
    try { if (/[?&]visits=1/.test(location.search || '')) enabled = true; } catch (e) {}
    if (!enabled) return;
    var anon = loadLS(ANON_KEY, '');
    if (!anon || anon.length < 8) { anon = 'hc' + randId(10) + randId(6); saveLS(ANON_KEY, anon); }
    try {
      fetch(SB_URL + '/rest/v1/rpc/hc_visit_hit', {
        method: 'POST',
        headers: { 'apikey': SB_KEY, 'Authorization': 'Bearer ' + SB_KEY, 'Content-Type': 'application/json' },
        body: JSON.stringify({ p_anon_id: anon })
      }).then(function (r) { return r.ok ? r.json() : null; }).then(function (j) {
        if (j && j.ok) { O.visits = j; hideVisits(); }
      }).catch(function () {});
    } catch (e) {}
  }

  /* =====================================================================
     QUICK MATCH QUEUE
     ===================================================================== */
  function quickStart() {
    flushNick();
    if (!O.ready) { try { toast('온라인 연결 중이에요…'); } catch (e) {} return; }
    if (O.quick.waiting) { quickCancel(); return; }
    if (O.room.code) leaveRoom();
    O.quick.waiting = true; O.quick.since = nowMs(); O.quick.offerTo = ''; O.quick.offerCode = ''; O.quick.offerAt = 0;
    var ch = makeChannel(QUEUE_CH);
    O.queueCh = ch;
    ch.on('broadcast', { event: 'q_offer' }, function (m) { onQuickOffer(m.payload); });
    var syncSoon = function () { setTimeout(onQueueSync, 50); };
    ch.on('presence', { event: 'sync' }, syncSoon);
    ch.on('presence', { event: 'join' }, syncSoon);
    ch.on('presence', { event: 'leave' }, syncSoon);
    ch.subscribe(function (status) {
      if (status === 'SUBSCRIBED') {
        try { ch.track({ id: O.cid, nick: O.nick, want: true, at: nowMs() }); } catch (e) {}
        onQueueSync();
      }
    });
    clearInterval(O.quick.iv);
    O.quick.iv = setInterval(onQueueSync, 650);
    clearInterval(O.quick.uiIv);
    O.quick.uiIv = setInterval(renderPanel, 400);
    renderPanel();
  }

  function quickCancel() {
    var was = O.quick.waiting;
    leaveQueue();
    if (was) { try { toast('매칭을 취소했어요'); } catch (e) {} }
  }

  function leaveQueue() {
    if (O.quick.iv) { clearInterval(O.quick.iv); O.quick.iv = 0; }
    if (O.quick.uiIv) { clearInterval(O.quick.uiIv); O.quick.uiIv = 0; }
    O.quick.waiting = false; O.quick.offerTo = ''; O.quick.offerCode = ''; O.quick.offerAt = 0;
    if (O.queueCh) {
      var qc = O.queueCh; O.queueCh = null;
      try { if (qc.untrack) qc.untrack(); } catch (e) {}
      try { qc.unsubscribe(); } catch (e) {}
    }
    renderPanel();
  }

  function sendQueueOffer(to, code) {
    if (!O.queueCh) return;
    try { O.queueCh.send({ type: 'broadcast', event: 'q_offer', payload: { from: O.cid, fromNick: O.nick, to: to, code: code, ts: nowMs() } }); } catch (e) {}
  }

  function onQueueSync() {
    if (!O.quick.waiting || !O.queueCh) return;
    if (O.room.code) return;
    var now = nowMs();
    var players = presPlayers(O.queueCh);
    var waiters = Object.keys(players).map(function (k) { return players[k]; })
      .filter(function (p) { return p.id && p.want !== false; });
    if (!waiters.some(function (w) { return w.id === O.cid; })) waiters.push({ id: O.cid, nick: O.nick, key: O.cid, want: true });
    waiters.sort(function (a, b) { return a.id < b.id ? -1 : (a.id > b.id ? 1 : 0); });
    var meIdx = -1;
    for (var i = 0; i < waiters.length; i++) if (waiters[i].id === O.cid) { meIdx = i; break; }
    if (meIdx === 0 && waiters.length >= 2 && now - O.quick.since > 500) {
      var target = waiters[1];
      // one-time decision: create room code and send offers for ~3s, then enter room & wait
      if (!O.quick.offerTo) {
        O.quick.offerTo = target.id; O.quick.offerCode = makeCode(); O.quick.offerAt = now;
        sendQueueOffer(target.id, O.quick.offerCode);
        log('q_offer->' + target.id + ':' + O.quick.offerCode);
        // enter the room immediately as host, targeted to this guest
        var code = O.quick.offerCode;
        leaveQueue();
        enterRoom(code, 'host', { forId: target.id, fromQuick: true });
        return;
      }
    }
  }

  function onQuickOffer(p) {
    if (!p || p.to !== O.cid || !O.quick.waiting || O.room.code) return;
    if (!/^[A-Z0-9]{4}$/.test(String(p.code || ''))) return;
    log('q_offer-recv:' + p.code);
    leaveQueue();
    enterRoom(p.code, 'guest', { hostId: p.from, hostNick: p.fromNick, fromQuick: true });
  }

  /* =====================================================================
     ROOM (friend code / quick match room)
     ===================================================================== */
  var ROOM_EVENTS = ['start', 'ack', 'state', 'req', 'deploy', 'emote', 'over', 'surrender', 'leave'];

  function enterRoom(code, role, extra) {
    flushNick();
    code = String(code || '').trim().toUpperCase();
    extra = extra || {};
    if (!/^[A-Z0-9]{4}$/.test(code)) { try { toast('방 코드는 4글자예요!'); } catch (e) {} return false; }
    if (!O.ready) { try { toast('온라인 연결 중이에요…'); } catch (e) {} return false; }
    leaveQueue();
    teardownRoom();
    O.room = { code: code, role: role,
      hostId: role === 'host' ? O.cid : (extra.hostId || ''),
      hostNick: role === 'host' ? O.nick : (extra.hostNick || ''),
      guestId: role === 'guest' ? O.cid : '',
      guestNick: role === 'guest' ? O.nick : '',
      hostDeck: null, guestDeck: null, started: false, joinedAt: nowMs(),
      forId: extra.forId || '', startTo: 0, startResendIv: 0, startCfg: null, waitTo: 0, hostMissingAt: 0, fromQuick: !!extra.fromQuick };
    O.battle = { role: '', active: false, oppId: '', oppNick: '', seq: 0, lastSnap: null, lastSnapAt: 0, pushIv: 0, watchIv: 0, overSent: false, endedLocal: false, lastDeployAt: 0, oppGoneAt: 0, lastFxId: 0 };
    var ch = makeChannel(ROOM_PREFIX + code);
    O.roomCh = ch;
    ROOM_EVENTS.forEach(function (ev) {
      ch.on('broadcast', { event: ev }, function (m) { onRoomMsg(ev, m.payload); });
    });
    var syncSoon = function () { setTimeout(onRoomPresence, 60); };
    ch.on('presence', { event: 'sync' }, syncSoon);
    ch.on('presence', { event: 'join' }, syncSoon);
    ch.on('presence', { event: 'leave' }, syncSoon);
    ch.subscribe(function (status) {
      log('room:' + code + ':' + status);
      if (status === 'SUBSCRIBED') trackRoom();
    });
    if (role === 'host' && extra.fromQuick) {
      clearTimeout(O.room.waitTo);
      O.room.waitTo = setTimeout(function () {
        if (O.room.code === code && !O.room.started && !O.battle.active && !O.room.guestId) {
          log('quick-room-timeout');
          leaveRoom();
          quickStart();
        }
      }, 5000);
    }
    renderPanel();
    return true;
  }

  function trackRoom() {
    if (!O.roomCh) return;
    try { O.roomCh.track({ id: O.cid, nick: O.nick, host: O.room.role === 'host', deck: (typeof SAVE !== 'undefined' && SAVE.deck ? SAVE.deck.slice() : null), forId: O.room.forId || '', at: nowMs() }); } catch (e) {}
  }

  function onRoomPresence() {
    if (!O.roomCh || !O.room.code) return;
    var now = nowMs();
    var players = presPlayers(O.roomCh);
    var others = Object.keys(players).map(function (k) { return players[k]; }).filter(function (p) { return p.id !== O.cid; });
    if (O.room.role === 'host') {
      var g = null;
      if (O.room.forId) g = others.filter(function (p) { return p.id === O.room.forId; })[0] || null;
      else g = others[0] || null;
      if (g) {
        O.room.hostMissingAt = 0;
        if (O.room.guestId !== g.id || O.room.guestNick !== g.nick) {
          O.room.guestId = g.id; O.room.guestNick = g.nick; O.room.guestDeck = g.deck || null;
        }
        if (!O.room.started && !O.count.active && !O.battle.active) scheduleHostStart();
      } else if (O.room.guestId && !O.room.started && !O.battle.active) {
        // guest left before start
        O.room.guestId = ''; O.room.guestNick = ''; O.room.guestDeck = null;
      }
      renderPanel();
    } else if (O.room.role === 'guest') {
      var h = others.filter(function (p) { return p.host || (O.room.hostId && p.id === O.room.hostId); })[0] || others[0] || null;
      if (h) {
        O.room.hostMissingAt = 0;
        if (O.room.hostId !== h.id || O.room.hostNick !== h.nick) { O.room.hostId = h.id; O.room.hostNick = h.nick; O.room.hostDeck = h.deck || null; }
        renderPanel();
      } else if (!O.room.started && !O.battle.active && O.room.joinedAt && now - O.room.joinedAt > 2200) {
        if (!O.room.hostMissingAt) O.room.hostMissingAt = now;
        else if (now - O.room.hostMissingAt > 2600) {
          try { toast('방을 찾을 수 없어요 😢'); } catch (e) {}
          leaveRoom();
          try { showScreen('lobby'); } catch (e) {}
        }
      }
    }
  }

  function scheduleHostStart() {
    if (O.room.role !== 'host' || O.room.started || O.room.startTo) return;
    O.room.startTo = setTimeout(function () {
      O.room.startTo = 0;
      if (O.room.role !== 'host' || O.room.started || !O.room.guestId || !O.roomCh) return;
      var players = presPlayers(O.roomCh);
      var g = players[O.room.guestId];
      if (!g) return;
      O.room.guestNick = g.nick || O.room.guestNick || '플레이어';
      O.room.guestDeck = (g.deck && g.deck.length === 8) ? g.deck.slice() : (O.room.guestDeck || DEFAULT_DECK.slice());
      O.room.hostNick = O.nick;
      O.room.hostDeck = SAVE.deck.slice();
      O.room.started = true;
      if (O.room.waitTo) { clearTimeout(O.room.waitTo); O.room.waitTo = 0; }
      var cfg = {
        mid: O.room.code + '-' + nowMs(),
        hostId: O.cid, hostNick: O.nick, hostDeck: SAVE.deck.slice(),
        guestId: O.room.guestId, guestNick: O.room.guestNick, guestDeck: O.room.guestDeck.slice(),
        delay: 3200, ts: nowMs()
      };
      O.room.startCfg = cfg;
      roomSend('start', cfg);
      log('host:start-sent');
      if (O.room.startResendIv) clearInterval(O.room.startResendIv);
      O.room.startResendIv = setInterval(function () {
        if (!O.roomCh || O.battle.active) { clearInterval(O.room.startResendIv); O.room.startResendIv = 0; return; }
        roomSend('start', cfg);
      }, 750);
      startCountdownAndBattle('host', cfg);
    }, 650);
  }

  function roomSend(ev, payload) {
    if (!O.roomCh) return;
    try { O.roomCh.send({ type: 'broadcast', event: ev, payload: payload }); } catch (e) {}
  }

  function onRoomMsg(ev, p) {
    if (!p) return;
    if (ev === 'state') { if (O.battle.role === 'guest') applySnap(p); return; }
    if (ev === 'deploy') { if (O.battle.role === 'guest') { try { playSound('deploy'); } catch (e) {} } return; }
    if (ev === 'req') { if (O.battle.role === 'host') hostOnReq(p); return; }
    if (ev === 'emote') { onEmote(p); return; }
    if (ev === 'start') { onGuestStart(p); return; }
    if (ev === 'ack') {
      if (O.room.role === 'host' && O.room.startResendIv) { clearInterval(O.room.startResendIv); O.room.startResendIv = 0; }
      return;
    }
    if (ev === 'surrender') { onOppSurrender(p); return; }
    if (ev === 'over') { if (O.battle.role === 'guest') onGuestOver(p); return; }
    if (ev === 'leave') {
      if (O.battle.active && p.from === O.battle.oppId && !G.ended) { /* presence watchdog will award */ }
      return;
    }
  }

  function onGuestStart(p) {
    if (O.room.role !== 'guest') return;
    if (O.battle.active || O.count.active) { roomSend('ack', { from: O.cid, mid: p.mid }); return; }
    if (!p.hostDeck || !Array.isArray(p.hostDeck)) return;
    O.room.started = true;
    O.room.hostId = p.hostId || O.room.hostId;
    O.room.hostNick = p.hostNick || O.room.hostNick || '상대';
    O.room.hostDeck = p.hostDeck.slice();
    O.room.guestId = O.cid; O.room.guestNick = O.nick;
    O.room.cfg = p;
    roomSend('ack', { from: O.cid, mid: p.mid });
    log('guest:start-recv');
    startCountdownAndBattle('guest', p);
  }

  /* =====================================================================
     COUNTDOWN 3-2-1
     ===================================================================== */
  function startCountdownAndBattle(role, cfg) {
    O.battle.role = role;
    var oppNick = role === 'host' ? (cfg.guestNick || '상대') : (cfg.hostNick || '상대');
    renderPanel();
    runCountdown(cfg.delay || 3200, '⚔️ ' + oppNick + ' 님과 대전!', function () {
      if (!O.roomCh || !O.room.code) return;
      if (role === 'host') hostStartBattle(cfg); else guestStartBattle(cfg);
    });
  }

  function runCountdown(ms, title, done) {
    cancelCountdown();
    var box = byId('hcCountdown'), num = byId('hcCountNum'), sub = byId('hcCountSub');
    if (!box || !num) { done(); return; }
    box.classList.add('on');
    if (sub) sub.textContent = title || '';
    var token = {};
    O.count = { active: true, token: token, t: 0 };
    var seq = ['3', '2', '1', '시작!'];
    var step = Math.max(500, Math.floor((ms || 3200) / 4));
    var i = 0;
    function show() {
      if (O.count.token !== token) return;
      num.textContent = seq[i];
      num.classList.remove('pop'); void num.offsetWidth; num.classList.add('pop');
      try { playSound(i < 3 ? 'click' : 'start'); } catch (e) {}
      i++;
      if (i < 4) { O.count.t = setTimeout(show, step); }
      else {
        O.count.t = setTimeout(function () {
          if (O.count.token !== token) return;
          O.count = { active: false, token: null, t: 0 };
          box.classList.remove('on');
          done();
        }, step);
      }
    }
    show();
  }
  function cancelCountdown() {
    if (O.count.t) clearTimeout(O.count.t);
    if (O.count.token) O.count.token = null;
    O.count = { active: false, token: null, t: 0 };
    var box = byId('hcCountdown'); if (box) box.classList.remove('on');
  }

  /* =====================================================================
     HOST BATTLE (authoritative simulation)
     ===================================================================== */
  function mkSideFromDeck(side, deck) {
    var d = deck;
    if (!Array.isArray(d) || d.length !== 8 || d.some(function (id) { return !CARDS[id]; }) || new Set(d).size !== 8) d = DEFAULT_DECK.slice();
    var q = shuffle(d.slice());
    return { side: side, deck: d.slice(), queue: q, nextPtr: 4, hand: q.slice(0, 4), next: q[4 % 8] };
  }

  function hostStartBattle(cfg) {
    if (!O.roomCh) return;
    G.online = true; G.onlineGuest = false;
    startBattle('normal');
    G.online = true; G.onlineSkipAI = true; G.onlineGuest = false; G.level = 'online';
    G.enemy = mkSideFromDeck(1, cfg.guestDeck);
    G.aiTimer = 99999;
    O.battle.role = 'host'; O.battle.active = true; O.battle.oppId = cfg.guestId; O.battle.oppNick = cfg.guestNick || '상대';
    O.battle.seq = 0; O.battle.overSent = false; O.battle.endedLocal = false;
    O.battle.oppGoneAt = 0; O.battle.lastSnapAt = nowMs();
    if (O.room.startResendIv) { clearInterval(O.room.startResendIv); O.room.startResendIv = 0; }
    if (O.battle.pushIv) clearInterval(O.battle.pushIv);
    O.battle.pushIv = setInterval(pushState, 90);
    if (O.battle.watchIv) clearInterval(O.battle.watchIv);
    O.battle.watchIv = setInterval(watchdog, 1000);
    pushState();
    renderEmotes();
    renderPanel();
  }

  function r2(v) { return Math.round(v * 100) / 100; }
  function r1(v) { return Math.round(v * 10) / 10; }
  function buildSnap() {
    /* runs ~11×/s on the host: plain Math.round instead of (+x.toFixed(n)) string round-trips */
    return {
      t: r2(G.time), ot: G.overtime ? 1 : 0, dbl: G.double ? 1 : 0,
      el: [r2(G.elixir[0]), r2(G.elixir[1])],
      cr: [G.crowns[0], G.crowns[1]],
      hand: (G.enemy && G.enemy.hand) ? G.enemy.hand.slice() : [],
      next: (G.enemy && G.enemy.next) || null,
      towers: G.towers.map(function (t) { return [t.id, t.side, t.kind, t.lane, Math.round(t.hp), t.alive ? 1 : 0, t.active ? 1 : 0, (t.frozen || 0) > 0 ? 1 : 0]; }),
      units: G.units.map(function (u) {
        return [u.id, u.side, u.def.id, r2(u.x), r2(u.y), Math.round(u.hp), Math.round(u.maxHp), u.deploy > 0 ? 1 : 0, u.stun > 0 ? 1 : 0, Math.round(u.shield || 0), r1(u.life || 0), (u.frozen || 0) > 0 ? 1 : 0, (u.buffT || 0) > 0 ? 1 : 0];
      }),
      zn: (G.zones || []).map(function (z) { return [z.kind === 'heal' ? 0 : 1, r1(z.x), r1(z.y), r1(z.r)]; }),
      bm: G.beams.filter(function (b) { return (b.kind === 'line' || b.kind === 'pillar') && b.life > 0; }).slice(-8).map(function (b) { return [r1(b.x1), r1(b.y1), r1(b.x2), r1(b.y2), b.color, r2(b.w || 0.2), b.kind === 'pillar' ? 1 : 0]; }),
      fx: (G.onlineFx || []).slice(-8).map(function (f) { return [f.id, f.k, f.x, f.y, f.r]; }),
      seq: ++O.battle.seq, ts: nowMs()
    };
  }

  function pushState() {
    if (O.battle.role !== 'host' || !O.battle.active || !O.roomCh) return;
    if (!G.player || !G.enemy) return;
    var snap = buildSnap();
    O.battle.lastSnap = snap; O.battle.lastSnapAt = nowMs();
    roomSend('state', snap);
  }

  function hostOnReq(p) {
    if (O.battle.role !== 'host' || !O.battle.active || G.ended) return;
    if (p.kind === 'deploy') {
      var card = CARDS[p.cardId];
      if (card && G.enemy) {
        var hx = +p.x, hy = +p.y; // already mirrored into host coordinates (side 1)
        var slot = G.enemy.hand.indexOf(p.cardId);
        if (slot >= 0 && G.elixir[1] + 1e-6 >= card.cost && canPlace(card, hx, hy, 1) && playCard(1, slot, hx, hy)) {
          log('host:guest-deploy:' + p.cardId);
        }
      }
      pushState();
    }
  }

  function onHostDeploy(cardId, x, y) {
    if (O.battle.role !== 'host' || !O.battle.active) return;
    roomSend('deploy', { cardId: cardId, x: 18 - x, y: 32 - y, ts: nowMs(), clientId: O.cid });
    pushState();
  }

  /* =====================================================================
     GUEST BATTLE (thin client, host snapshots + interpolation)
     ===================================================================== */
  function guestStartBattle(cfg) {
    G.online = true; G.onlineGuest = true;
    startBattle('normal');
    G.online = true; G.onlineSkipAI = true; G.onlineGuest = true; G.level = 'online';
    G.player = { side: 0, deck: (SAVE.deck || DEFAULT_DECK).slice(), queue: [], nextPtr: 0, hand: [], next: null };
    G.enemy = { side: 1, deck: (cfg.hostDeck || DEFAULT_DECK).slice(), queue: [], nextPtr: 0, hand: [], next: null };
    G.units = []; G.crowns = [0, 0]; G.elixir = [5, 5]; G.time = 180; G.overtime = false; G.double = false;
    G._snapOt = false; G._snapDbl = false; G.hitFlash = 0;
    G.selected = -1; G.preview = null; G.drag = null; G.dragStart = null;
    G.handEls = [];
    try { el.handCards.innerHTML = ''; } catch (e) {}
    O.battle.role = 'guest'; O.battle.active = true; O.battle.oppId = cfg.hostId; O.battle.oppNick = cfg.hostNick || '상대';
    O.battle.seq = 0; O.battle.overSent = false; O.battle.endedLocal = false;
    O.battle.oppGoneAt = 0; O.battle.lastSnapAt = nowMs(); O.battle.lastSnap = null; O.battle.lastDeployAt = 0; O.battle.lastFxId = 0;
    if (O.battle.watchIv) clearInterval(O.battle.watchIv);
    O.battle.watchIv = setInterval(watchdog, 1000);
    renderEmotes();
    renderPanel();
  }

  function sameArr(a, b) {
    if (!a || !b || a.length !== b.length) return false;
    for (var i = 0; i < a.length; i++) if (a[i] !== b[i]) return false;
    return true;
  }

  function applySnap(snap) {
    if (O.battle.role !== 'guest' || !snap) return;
    if (!G.onlineGuest || G.screen !== 'battle') return;
    O.battle.lastSnap = snap; O.battle.lastSnapAt = nowMs();

    /* towers: guest view = host board rotated 180° (x' = 18 - x, y' = 32 - y).
       A 180° rotation swaps LEFT/RIGHT lanes: host's LEFT princess tower (lane 0, x=4.3)
       is the guest's RIGHT princess tower (lane 1, x=13.7) and vice versa. Earlier builds kept
       the host's lane index, so the guest saw the wrong tower lose HP when attacking the tower
       right in front of it. */
    var myTowers = {};
    G.towers.forEach(function (t) { myTowers[(t.side === 0 ? 'me' : 'op') + ':' + t.kind + ':' + t.lane] = t; });
    var nextTowers = [];
    (snap.towers || []).forEach(function (a) {
      var id = a[0], side = a[1], kind = a[2], lane = a[3], hp = a[4], alive = !!a[5], active = !!a[6], frozenT = !!a[7];
      var gs = 1 - side;
      var glane = (kind === 'princess') ? (lane === 0 ? 1 : 0) : lane;
      var p = null;
      for (var i = 0; i < TOWER_POS.length; i++) {
        var tp = TOWER_POS[i];
        if (tp.side === gs && tp.kind === kind && tp.lane === glane) { p = tp; break; }
      }
      if (!p) for (var j = 0; j < TOWER_POS.length; j++) { var tq = TOWER_POS[j]; if (tq.side === gs && tq.kind === kind) { p = tq; break; } }
      if (!p) return;
      var d = TOWER_DEF[kind];
      var prev = myTowers[(gs === 0 ? 'me' : 'op') + ':' + kind + ':' + glane];
      var flash = 0, recoil = 0;
      if (prev) {
        if (hp < prev.hp) flash = 0.14;
        else if (prev.flash > 0) flash = Math.max(0, prev.flash - 0.08);
        if (prev.recoil > 0) recoil = Math.max(0, prev.recoil - 0.1);
        if (prev.alive && !alive) {
          // tower destroyed! (v2.4: shared burst fx — debris, double ring, strong shake, hit flash)
          try { if (typeof towerBurstFx === 'function') towerBurstFx(p.x, p.y, kind === 'king'); else addExplosion(p.x, p.y - 0.6, Math.max(1.2, d.radius * 1.3), '#ffb347', 22); } catch (e) {}
          try { G.shake = Math.max(G.shake, 0.7); playSound('towerDown'); } catch (e) {}
          try { showBanner(gs === 1 ? '👑 적 타워 파괴!' : '💥 아군 타워 파괴!', 'mini'); } catch (e) {}
          if (gs === 1) { try { if (window.__hcRecordTower) window.__hcRecordTower(); } catch (e) {} }
        }
      }
      nextTowers.push(Object.assign(prev || {}, { id: id, side: gs, kind: kind, lane: glane, x: p.x, y: p.y, hp: hp, maxHp: d.hp, dmg: d.dmg, hitSpeed: d.hitSpeed, range: d.range, radius: d.radius, alive: alive, active: active, atkCd: 0.5, think: 0, target: null, flash: flash, recoil: recoil, frozen: frozenT ? 0.3 : 0 }));
    });
    G.towers = nextTowers;

    /* crowns: host view → guest view */
    G.crowns = [snap.cr[1], snap.cr[0]];
    /* timer / phases (v2.4: guest also announces 2× elixir / sudden-death transitions) */
    var wasOt = !!G._snapOt, wasDbl = !!G._snapDbl;
    G.time = snap.t; G.overtime = !!snap.ot; G.double = !!snap.dbl;
    if (G.overtime && !wasOt) {
      try { showBanner('🔥 서든 데스 연장전!', 'overtime'); playSound('overtime'); } catch (e) {}
    } else if (G.double && !G.overtime && !wasDbl) {
      try { showBanner('⚡ 2× 더블 엘릭서!', 'double'); playSound('double'); } catch (e) {}
    }
    G._snapOt = G.overtime; G._snapDbl = G.double;
    /* elixir: guest is host's side 1 */
    G.elixir[0] = snap.el[1]; G.elixir[1] = snap.el[0];

    /* hand */
    if (G.player && snap.hand) {
      if (!sameArr(G.player.hand, snap.hand)) {
        G.player.hand = snap.hand.slice();
        G.player.next = snap.next;
        try { renderHand(); } catch (e) {}
      } else if (G.player.next !== snap.next) {
        G.player.next = snap.next;
        var nid = snap.next;
        if (nid && CARDS[nid] && el.nextCard) {
          el.nextCard.style.setProperty('--rar', RARITY[CARDS[nid].rarity].c);
          el.nextCard.innerHTML = '<div class="hcard-art">' + PORTRAIT[nid] + '</div>';
        }
      }
    }

    /* units */
    var prev = {};
    G.units.forEach(function (u) { prev[u.id] = u; });
    var seen = {};
    var out = [];
    (snap.units || []).forEach(function (a) {
      var id = a[0], side = a[1], defId = a[2], x = a[3], y = a[4], hp = a[5], maxHp = a[6], deploying = !!a[7], stunned = !!a[8], shield = a[9] || 0, life = a[10] || 0, frozenU = !!a[11], buffed = !!a[12];
      var def = CARDS[defId]; if (!def) return;
      var gs = 1 - side;
      var gx = 18 - x, gy = 32 - y;
      seen[id] = 1;
      var old = prev[id];
      if (old) {
        old._tx = gx; old._ty = gy;
        if (hp < old.hp) old.flash = 0.13;
        old.hp = hp; old.maxHp = maxHp; old.shield = shield; old.life = life;
        if (stunned) old.stun = Math.max(old.stun, 0.2);
        if (deploying) old.deploy = Math.max(old.deploy, 0.12);
        old.frozen = frozenU ? 0.3 : 0; old.buffT = buffed ? 0.3 : 0;
        out.push(old);
      } else {
        var u = {
          id: id, side: gs, def: def, x: gx, y: gy, _tx: gx, _ty: gy, hp: hp, maxHp: maxHp, radius: def.radius,
          deploy: deploying ? 0.55 : 0, atkCd: 0.2, atkAnim: 0, think: 0, target: null, dead: false,
          stun: stunned ? 0.2 : 0, slowT: 0, frozen: frozenU ? 0.3 : 0, buffT: buffed ? 0.3 : 0, beamT: 0, beamTg: null, flash: 0, firstHit: true, shield: shield, life: life,
          bob: Math.random() * 6.28, spawnT: 0, spawnCd: 0, ttl: 0, facId: 0
        };
        G.rings.push({ x: gx, y: gy, r: (def.radius || 0.4) * 0.9, grow: 2.0, life: 0.45, max: 0.45, color: gs === 0 ? '#7ec8ff' : '#ff9aa5' });
        out.push(u);
      }
    });
    /* poof for units that vanished from host snapshot */
    for (var pid in prev) {
      if (!seen[pid]) {
        var pu = prev[pid];
        try { addSparks(pu.x, pu.y - 0.2, 6, pu.side === 0 ? '#8fc7ff' : '#ff9aa5'); } catch (e) {}
        try { G.particles.push({ x: pu.x, y: pu.y - 0.2, vx: 0, vy: 0, life: 0.28, max: 0.28, size: pu.radius * 2.1, color: 'rgba(255,255,255,.7)', shape: 'ring' }); } catch (e) {}
        try { throttleSound('die', 160); } catch (e) {}
      }
    }
    G.units = out;

    /* zones (visual only on guest) */
    G.zones = (snap.zn || []).map(function (z) {
      return { kind: z[0] === 0 ? 'heal' : 'buff', x: 18 - z[1], y: 32 - z[2], r: z[3], t: 1, total: 1, tick: 999 };
    });
    /* beams (inferno / breath / laser / repulsor pillar) — host coordinates → guest 180° rotation */
    (snap.bm || []).forEach(function (b) {
      try {
        var pillar = !!b[6];
        var blife = pillar ? 0.42 : 0.18;
        G.beams.push({ x1: 18 - b[0], y1: 32 - b[1], x2: 18 - b[2], y2: 32 - b[3], life: blife, max: blife, color: b[4], w: b[5], kind: pillar ? 'pillar' : 'line' });
      } catch (e) {}
    });
    /* one-shot spell fx events (freeze / heal / buff) */
    (snap.fx || []).forEach(function (f) {
      if (f[0] <= (O.battle.lastFxId || 0)) return;
      O.battle.lastFxId = f[0];
      var fx = 18 - f[2], fy = 32 - f[3], fr = f[4] || 1;
      try {
        if (f[1] === 'freeze') { G.rings.push({ x: fx, y: fy, r: fr * 0.3, grow: fr * 1.8, life: 0.6, max: 0.6, color: '#8fe8ff' }); addSparks(fx, fy, 8, '#dff8ff'); addPop(fx, fy - 1.2, '동결!', '#9fe8ff', 1.0); playSound('freeze'); }
        else if (f[1] === 'heal') { G.rings.push({ x: fx, y: fy, r: fr * 0.4, grow: fr * 1.6, life: 0.55, max: 0.55, color: '#6ee7a0' }); playSound('heal'); }
        else if (f[1] === 'buff') { G.rings.push({ x: fx, y: fy, r: fr * 0.4, grow: fr * 1.6, life: 0.55, max: 0.55, color: '#ffd23f' }); playSound('buff'); }
        else if (f[1] === 'meteor') { G.decals.push({ x: fx, y: fy, r: fr * 0.85, life: 6, max: 6 }); addExplosion(fx, fy, fr, '#ff8a1f', 26); G.shake = Math.max(G.shake, 0.55); playSound('meteor'); }
        else if (f[1] === 'repulsor') { G.shake = Math.max(G.shake, 0.3); playSound('beamBig'); }
      } catch (e) {}
    });
  }

  function guestTick(dt) {
    if (G.ended) { try { updateFx(dt); } catch (e) {} return; }
    var lerp = Math.min(1, dt * 15);
    for (var i = 0; i < G.units.length; i++) {
      var u = G.units[i];
      if (u._tx !== undefined) { u.x += (u._tx - u.x) * lerp; u.y += (u._ty - u.y) * lerp; }
      if (u.flash > 0) u.flash = Math.max(0, u.flash - dt);
      if (u.atkAnim > 0) u.atkAnim = Math.max(0, u.atkAnim - dt);
      if (u.deploy > 0) u.deploy = Math.max(0, u.deploy - dt);
      if (u.stun > 0) u.stun = Math.max(0, u.stun - dt);
      if (u.frozen > 0) u.frozen = Math.max(0, u.frozen - dt);
      if (u.buffT > 0) u.buffT = Math.max(0, u.buffT - dt);
      if (u.spawnT < 0.5) u.spawnT += dt;
    }
    for (var t = 0; t < G.towers.length; t++) {
      var tw = G.towers[t];
      if (tw.flash > 0) tw.flash = Math.max(0, tw.flash - dt);
      if (tw.recoil > 0) tw.recoil = Math.max(0, tw.recoil - dt);
      if (tw.frozen > 0) tw.frozen = Math.max(0, tw.frozen - dt);
    }
    if (O.battle.lastSnap) {
      var el = (nowMs() - O.battle.lastSnapAt) / 1000;
      G.time = Math.max(0, O.battle.lastSnap.t - el);
      var rate = (G.double || G.overtime) ? 1 / 1.4 : 1 / 2.8;
      if (G.elixir[0] < 10) G.elixir[0] = Math.min(10, G.elixir[0] + dt * rate);
    }
    try { updateFx(dt); } catch (e) {}
  }

  function guestPlace(slot, x, y) {
    if (!G.active || G.ended || O.battle.role !== 'guest') return false;
    var id = G.player && G.player.hand[slot];
    if (!id || !CARDS[id]) return false;
    var c = CARDS[id];
    if (G.elixir[0] + 1e-6 < c.cost) { try { toast('⚡ 엘릭서가 부족해요!'); playSound('deny'); } catch (e) {} return false; }
    if (!canPlace(c, x, y, 0)) { try { toast(c.type === 'spell' ? '아레나 안에 놓아 주세요!' : '내 진영에만 놓을 수 있어요!'); playSound('deny'); } catch (e) {} return false; }
    if (nowMs() - (O.battle.lastDeployAt || 0) < 100) return false;
    O.battle.lastDeployAt = nowMs();
    roomSend('req', { kind: 'deploy', cardId: id, x: 18 - x, y: 32 - y, ts: nowMs(), clientId: O.cid });
    // optimistic local feedback (host snapshot corrects state right after)
    G.elixir[0] = Math.max(0, G.elixir[0] - c.cost);
    /* v2.5: guest highlight counter — same G.match tracking as the host/local playCard path */
    try { if (c.type !== 'spell' && window.__hcRecordSummon) window.__hcRecordSummon(c); } catch (e) {}
    /* v2.6: guest spell cast counts toward the spell achievement (same as the host/local playCard path) */
    try { if (c.type === 'spell' && window.__hcRecordSpell) window.__hcRecordSpell(c); } catch (e) {}
    try {
      Sound.ensure(); playSound('deploy');
      G.rings.push({ x: x, y: y, r: (c.radius || 0.4) * 0.9, grow: 2.0, life: 0.45, max: 0.45, color: '#7ec8ff' });
    } catch (e) {}
    G.selected = -1; G.preview = null; G.drag = null; G.dragStart = null;
    try { updateHandState(); } catch (e) {}
    return true;
  }

  /* =====================================================================
     END / SURRENDER / DISCONNECT
     ===================================================================== */
  function onEngineEnd(winner, reason) {
    if (!G.online) return;
    if (O.battle.role === 'host' && !O.battle.overSent) {
      O.battle.overSent = true;
      pushState();
      roomSend('over', { winner: winner, reason: reason, ts: nowMs() });
      var iv = O.battle.pushIv;
      setTimeout(function () { if (O.battle.pushIv === iv && iv) { clearInterval(iv); O.battle.pushIv = 0; } }, 500);
    }
  }

  function onGuestOver(p) {
    if (O.battle.role !== 'guest' || G.ended || O.battle.endedLocal) return;
    O.battle.endedLocal = true;
    var w = p.winner;
    var wg = (w === -1) ? -1 : (w === 0 ? 1 : 0);
    try { endBattle(wg, p.reason || 'time'); } catch (e) {}
  }

  function surrender() {
    if (!G.online || !O.battle.active || G.ended) return false;
    roomSend('surrender', { from: O.cid, ts: nowMs() });
    endBattle(1, 'surrender');
    return true;
  }
  function onOppSurrender(p) {
    if (!p || p.from === O.cid) return;
    if (G.ended || !O.battle.active) return;
    endBattle(0, 'surrender');
  }

  function watchdog() {
    if (!O.battle.active || G.ended || !O.roomCh) return;
    if (G.screen !== 'battle') return;
    var players = presPlayers(O.roomCh);
    var present = false;
    if (O.battle.role === 'host') present = !!players[O.battle.oppId];
    else {
      present = !!players[O.battle.oppId];
      if (!present) {
        var ks = Object.keys(players);
        for (var i = 0; i < ks.length; i++) if (ks[i] !== O.cid) { present = true; break; }
      }
    }
    var now = nowMs();
    if (present) { O.battle.oppGoneAt = 0; return; }
    if (!O.battle.oppGoneAt) { O.battle.oppGoneAt = now; return; }
    if (now - O.battle.oppGoneAt > 10000) {
      O.battle.oppGoneAt = 0;
      log('watchdog:forfeit-win');
      if (!G.ended) endBattle(0, 'disconnect');
    }
  }

  /* =====================================================================
     EMOTES
     ===================================================================== */
  function renderEmotes() {
    var bar = byId('hcEmotes');
    if (!bar) return;
    if (bar.dataset.built) return;
    bar.innerHTML = '';
    EMOTES.forEach(function (em) {
      var b = document.createElement('button');
      b.type = 'button'; b.className = 'hc-emote'; b.dataset.em = em; b.textContent = em; b.setAttribute('aria-label', '이모트 ' + em);
      b.addEventListener('click', function (ev) { ev.preventDefault(); sendEmote(em); });
      bar.appendChild(b);
    });
    bar.dataset.built = '1';
  }
  function showBubble(who, emoji) {
    var node = byId(who === 'me' ? 'hcBubbleMe' : 'hcBubbleOpp');
    if (!node) return;
    node.textContent = emoji;
    node.classList.remove('show'); void node.offsetWidth; node.classList.add('show');
    clearTimeout(node._to);
    node._to = setTimeout(function () { node.classList.remove('show'); }, 2200);
  }
  function sendEmote(emoji) {
    if (!O.battle.active || G.screen !== 'battle') return;
    var ts = nowMs();
    showBubble('me', emoji);
    O.lastEmoteOut = { emoji: emoji, at: ts };
    O.emotes.push({ dir: 'out', emoji: emoji, ts: ts });
    if (O.emotes.length > 30) O.emotes.shift();
    roomSend('emote', { from: O.cid, nick: O.nick, emoji: emoji, ts: ts });
  }
  function onEmote(p) {
    if (!p || p.from === O.cid || EMOTES.indexOf(p.emoji) < 0) return;
    showBubble('opp', p.emoji);
    O.lastEmote = { from: p.from, emoji: p.emoji, at: nowMs() };
    O.emotes.push({ dir: 'in', emoji: p.emoji, from: p.from, ts: nowMs() });
    if (O.emotes.length > 30) O.emotes.shift();
    try { playSound('pop'); } catch (e) {}
  }

  /* =====================================================================
     CLEANUP / RESULT ACTIONS
     ===================================================================== */
  function teardownRoom() {
    cancelCountdown();
    if (O.room.startTo) { clearTimeout(O.room.startTo); O.room.startTo = 0; }
    if (O.room.startResendIv) { clearInterval(O.room.startResendIv); O.room.startResendIv = 0; }
    if (O.room.waitTo) { clearTimeout(O.room.waitTo); O.room.waitTo = 0; }
    if (O.battle.pushIv) { clearInterval(O.battle.pushIv); O.battle.pushIv = 0; }
    if (O.battle.watchIv) { clearInterval(O.battle.watchIv); O.battle.watchIv = 0; }
    if (O.roomCh) {
      var rc = O.roomCh; O.roomCh = null;
      try { rc.send({ type: 'broadcast', event: 'leave', payload: { from: O.cid } }); } catch (e) {}
      try { if (rc.untrack) rc.untrack(); } catch (e) {}
      try { rc.unsubscribe(); } catch (e) {}
    }
  }

  function leaveRoom() {
    teardownRoom();
    O.room = { code: '', role: '', hostId: '', hostNick: '', guestId: '', guestNick: '', hostDeck: null, guestDeck: null, started: false, joinedAt: 0, forId: '', startTo: 0, startResendIv: 0, startCfg: null, waitTo: 0, hostMissingAt: 0 };
    O.battle = { role: '', active: false, oppId: '', oppNick: '', seq: 0, lastSnap: null, lastSnapAt: 0, pushIv: 0, watchIv: 0, overSent: false, endedLocal: false, lastDeployAt: 0, oppGoneAt: 0 };
    if (typeof G !== 'undefined') { G.online = false; G.onlineGuest = false; G.onlineSkipAI = false; }
    renderPanel();
  }

  function onLobbyClick() { leaveRoom(); }

  function onAgain() {
    leaveRoom();
    try { G.active = false; showScreen('lobby'); } catch (e) {}
    setTimeout(function () { quickStart(); }, 400);
    return true;
  }

  function resultSubText(r) {
    if (!r) return '';
    if (r.winner === 0) {
      if (r.reason === 'disconnect') return '🏆 상대가 떠나 불계승!';
      if (r.reason === 'surrender') return '🏆 상대가 항복했어요!';
      return '🌐 실시간 1:1 대전 승리!';
    }
    if (r.winner === 1) {
      if (r.reason === 'surrender') return '전투를 포기했어요';
      if (r.reason === 'disconnect') return '상대와의 연결이 끊겼어요…';
      return '다음엔 이길 수 있어요!';
    }
    return '막상막하 승부였어요!';
  }

  /* =====================================================================
     LOBBY PANEL UI
     ===================================================================== */
  function setText(id, t) { var n = byId(id); if (n && n.textContent !== t) n.textContent = t; }

  function renderPanel() {
    var badge = byId('hcOnlineNum');
    if (badge) { var s = String(O.onlineCount || 1); if (badge.textContent !== s) badge.textContent = s; }
    var net = byId('hcNetStatus');
    if (net) {
      var cls = O.mode === 'offline' ? 'off' : (O.ready ? 'on' : 'wait');
      if (net.dataset.st !== cls) {
        net.dataset.st = cls;
        net.textContent = cls === 'on' ? (O.mode === 'raw' ? '🟢 온라인 연결됨 (기본 모드)' : '🟢 온라인 연결됨') : (cls === 'off' ? '🔴 오프라인 — AI 대전은 정상 동작해요' : '⏳ 온라인 연결 중…');
      }
    }
    var qb = byId('hcQuickBtn');
    if (qb) {
      var qt = O.quick.waiting ? '⏳ 매칭 취소' : '⚔️ 빠른 매칭';
      if (qb.textContent !== qt) qb.textContent = qt;
      qb.classList.toggle('waiting', O.quick.waiting);
      qb.disabled = !O.ready;
    }
    var qs = byId('hcQuickStatus');
    if (qs) {
      if (O.quick.waiting) {
        qs.hidden = false;
        var sec = Math.max(0, Math.floor((nowMs() - O.quick.since) / 1000));
        setText('hcQuickStatusText', '상대를 찾는 중… ' + sec + '초' + (O.quick.offerTo ? ' · 상대 발견! 방 입장 중…' : ''));
      } else qs.hidden = true;
    }
    var inRoom = !!O.room.code;
    var fr = byId('hcFriendRow'); if (fr) fr.hidden = inRoom;
    var rb = byId('hcRoomBox'); if (rb) rb.hidden = !inRoom;
    if (inRoom) {
      setText('hcRoomCode', O.room.code);
      var st;
      if (O.battle.active && G && G.screen === 'battle') st = '⚔️ 전투 중 — ' + (O.battle.oppNick || '상대');
      else if (O.room.started) st = '⚔️ 곧 대전 시작!';
      else if (O.room.role === 'host') st = O.room.guestId ? ((O.room.guestNick || '상대') + ' 님이 입장했어요!') : '상대 입장 대기 중… 공유 링크를 보내세요!';
      else st = (O.room.hostNick ? (O.room.hostNick + ' 님의 방') : '방 입장 중…') + ' · 상대를 기다리는 중';
      setText('hcRoomStatus', st);
    }
    /* Visitor count is private (v2.3, silent-only): the badge never shows for players. */
    hideVisits();
    var mo = byId('hcMakeBtn'), jb = byId('hcJoinBtn');
    if (mo) mo.disabled = !O.ready;
    if (jb) jb.disabled = !O.ready || inRoom;
  }

  function copyShareLink() {
    var code = O.room.code;
    if (!code) return;
    var url = location.origin + location.pathname + '?room=' + code;
    var done = function () { try { toast('🔗 링크 복사됨! 친구에게 보내세요'); } catch (e) {} };
    try {
      if (navigator.clipboard && navigator.clipboard.writeText) {
        navigator.clipboard.writeText(url).then(done).catch(function () { fallbackCopy(url); done(); });
        return;
      }
    } catch (e) {}
    fallbackCopy(url); done();
  }
  function fallbackCopy(text) {
    try {
      var ta = document.createElement('textarea');
      ta.value = text; ta.style.position = 'fixed'; ta.style.left = '-999px';
      document.body.appendChild(ta); ta.select(); document.execCommand('copy'); document.body.removeChild(ta);
    } catch (e) {}
  }

  function maybeAutoJoinFromUrl() {
    try {
      var m = /[?&]room=([A-Za-z0-9]{4})(?:&|$)/.exec(location.search || '');
      if (!m) return;
      var code = m[1].toUpperCase();
      var inp = byId('hcCodeInput'); if (inp) inp.value = code;
      if (!O.room.code && O.ready) enterRoom(code, 'guest', {});
    } catch (e) {}
  }

  /* =====================================================================
     NICKNAME INPUT
     - The field is NEVER rewritten while the user is typing or when it is
       empty (it used to snap back to '플레이어' after 300ms and during Korean
       IME composition on iPhone Safari).
     - '' in the field / in localStorage means "use the default 플레이어".
     ===================================================================== */
  var _nickEl = null;
  var _nickComposing = false;
  var _nickTmr = 0;

  function storeNickRaw(raw) {
    try { if (raw) localStorage.setItem(NICK_KEY, raw); else localStorage.removeItem(NICK_KEY); } catch (e) {}
  }

  function retrackNick() {
    if (O.lobbyCh && O.ready) { try { O.lobbyCh.track({ id: O.cid, nick: O.nick, at: nowMs() }); } catch (e) {} }
    if (O.queueCh) { try { O.queueCh.track({ id: O.cid, nick: O.nick, want: true, at: nowMs() }); } catch (e) {} }
    if (O.roomCh) trackRoom();
  }

  function applyNickFromInput(normalize) {
    if (!_nickEl) return;
    var raw = rawNick(_nickEl.value);
    /* normalize = strip forbidden chars / slice to 12 — never fill in a placeholder */
    if (normalize && _nickEl.value !== raw) _nickEl.value = raw;
    storeNickRaw(raw);
    var next = raw || '플레이어';
    if (next !== O.nick) { O.nick = next; retrackNick(); }
  }

  function flushNick() {
    if (_nickTmr) { clearTimeout(_nickTmr); _nickTmr = 0; }
    if (!_nickEl) return;
    applyNickFromInput(!_nickComposing);
  }

  function scheduleNickSave() {
    if (_nickTmr) clearTimeout(_nickTmr);
    _nickTmr = setTimeout(function () {
      _nickTmr = 0;
      if (_nickComposing) return;
      applyNickFromInput(false);
    }, 300);
  }

  function bindUI() {
    var nick = byId('hcNick');
    if (nick) {
      _nickEl = nick;
      var savedRaw = rawNick(loadLS(NICK_KEY, ''));
      nick.value = (savedRaw && savedRaw !== '플레이어') ? savedRaw : '';
      nick.addEventListener('compositionstart', function () { _nickComposing = true; });
      nick.addEventListener('compositionend', function () { _nickComposing = false; scheduleNickSave(); });
      nick.addEventListener('input', function (ev) {
        if (_nickComposing || (ev && ev.isComposing)) return;
        scheduleNickSave();
      });
      nick.addEventListener('change', function () { flushNick(); });
      nick.addEventListener('blur', function () { flushNick(); });
    }
    var qb = byId('hcQuickBtn');
    if (qb) qb.addEventListener('click', function () { try { Sound.play('click'); } catch (e) {} quickStart(); });
    var mb = byId('hcMakeBtn');
    if (mb) mb.addEventListener('click', function () {
      try { Sound.play('click'); } catch (e) {}
      if (!O.ready) { try { toast('온라인 연결 중이에요…'); } catch (e) {} return; }
      if (O.quick.waiting) leaveQueue();
      enterRoom(makeCode(), 'host', {});
    });
    var jb = byId('hcJoinBtn');
    if (jb) jb.addEventListener('click', function () {
      try { Sound.play('click'); } catch (e) {}
      var inp = byId('hcCodeInput');
      var code = String((inp && inp.value) || '').trim().toUpperCase();
      if (inp) inp.value = code;
      if (!/^[A-Z0-9]{4}$/.test(code)) { try { toast('방 코드 4글자를 입력해 주세요!'); } catch (e) {} return; }
      if (O.quick.waiting) leaveQueue();
      enterRoom(code, 'guest', {});
    });
    var ci = byId('hcCodeInput');
    if (ci) {
      ci.addEventListener('input', function () { ci.value = ci.value.toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 4); });
      ci.addEventListener('keydown', function (ev) { if (ev.key === 'Enter') { ev.preventDefault(); if (jb) jb.click(); } });
    }
    var cp = byId('hcCopyBtn');
    if (cp) cp.addEventListener('click', function () { try { Sound.play('click'); } catch (e) {} copyShareLink(); });
    var lv = byId('hcLeaveBtn');
    if (lv) lv.addEventListener('click', function () {
      try { Sound.play('click'); } catch (e) {}
      leaveRoom();
      try { toast('방에서 나왔어요'); } catch (e) {}
    });
  }

  /* =====================================================================
     PUBLIC HOOKS + TEST API
     ===================================================================== */
  window.HCOnline = {
    guestActive: function () { return !!(typeof G !== 'undefined' && G.onlineGuest && O.battle.active && O.battle.role === 'guest'); },
    guestTick: guestTick,
    guestPlace: guestPlace,
    onHostDeploy: onHostDeploy,
    onEngineEnd: onEngineEnd,
    surrender: surrender,
    resultSubText: resultSubText,
    onLobbyClick: onLobbyClick,
    onAgain: onAgain
  };

  window.__hcOnline = {
    info: function () {
      return {
        ready: O.ready, mode: O.mode, cid: O.cid, nick: O.nick, onlineCount: O.onlineCount,
        quick: { waiting: O.quick.waiting, since: O.quick.since, offerTo: O.quick.offerTo, offerCode: O.quick.offerCode },
        room: { code: O.room.code, role: O.room.role, hostId: O.room.hostId, hostNick: O.room.hostNick, guestId: O.room.guestId, guestNick: O.room.guestNick, started: O.room.started },
        battle: { role: O.battle.role, active: O.battle.active, oppId: O.battle.oppId, oppNick: O.battle.oppNick, seq: O.battle.seq, lastSnapAt: O.battle.lastSnapAt, overSent: O.battle.overSent },
        countdown: O.count.active,
        lastEmote: O.lastEmote, lastEmoteOut: O.lastEmoteOut, emotes: O.emotes.slice(-10),
        log: O.log.slice(-30)
      };
    },
    quickStart: quickStart, quickCancel: quickCancel,
    createRoom: function (code) { return enterRoom(code || makeCode(), 'host', {}); },
    joinRoom: function (code) { return enterRoom(code, 'guest', {}); },
    leaveRoom: leaveRoom,
    sendEmote: sendEmote,
    flushNick: flushNick,
    setNick: function (n) {
      var raw = rawNick(n);
      O.nick = raw || '플레이어';
      storeNickRaw(raw);
      if (_nickEl) _nickEl.value = raw;
      retrackNick();
    },
    copyLink: function () { return location.origin + location.pathname + '?room=' + O.room.code; }
  };

  function boot() {
    O.cid = getCid();
    O.nick = getNick();
    bindUI();
    renderPanel();
    connectOnline();
  }

  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', boot);
  else boot();
})();
