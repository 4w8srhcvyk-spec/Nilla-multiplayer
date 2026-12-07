// Клиент мультиплеера для nilla вне Claude: подключается к server.js и
// повторяет интерфейс "комнаты", который использует игра.
(function () {
  if (window.claude) return;
  var SERVER = window.NILLA_SERVER || ((location.protocol === 'https:' ? 'wss://' : 'ws://') + location.host);
  var ROOM = window.NILLA_ROOM || 'lobby';
  var handlers = {}, peersMap = {}, myId = null, ws = null, peerCbs = [], ready = null, queue = [], myPres = {};
  function mk(id, pres, isMe) { return { peer: id, kind: 'viewer', isMe: !!isMe, sameTab: !!isMe, presence: pres || {}, updatedAt: Date.now() }; }
  function list() { var a = []; for (var k in peersMap) a.push(peersMap[k]); return a; }
  function notify(joined, left, updated) {
    var ch = { peers: list(), joined: joined, left: left, updated: updated };
    peerCbs.forEach(function (cb) { try { cb(ch); } catch (e) { /* ошибка в обработчике игры */ } });
  }
  function send(o) {
    var s = JSON.stringify(o);
    if (ws && ws.readyState === 1) ws.send(s); else queue.push(s);
  }
  function connect() {
    return new Promise(function (res, rej) {
      var done = false;
      try { ws = new WebSocket(SERVER + '/?room=' + encodeURIComponent(ROOM)); } catch (e) { rej(e); return; }
      ws.onopen = function () { queue.forEach(function (s) { ws.send(s); }); queue = []; };
      ws.onmessage = function (ev) {
        var m; try { m = JSON.parse(ev.data); } catch (e) { return; }
        if (m.t === 'hello') {
          myId = m.id; peersMap = {};
          peersMap[myId] = mk(myId, myPres, true);
          (m.peers || []).forEach(function (p) { if (p.id !== myId) peersMap[p.id] = mk(p.id, p.p); });
          if (!done) { done = true; res(); }
          notify(list(), [], []);
        } else if (m.t === 'join') {
          if (!peersMap[m.id]) { peersMap[m.id] = mk(m.id, m.p); notify([peersMap[m.id]], [], []); }
        } else if (m.t === 'pres') {
          var p = peersMap[m.id];
          if (!p) { p = peersMap[m.id] = mk(m.id, m.p); }
          else { p.presence = Object.assign({}, p.presence, m.p); p.updatedAt = Date.now(); }
          notify([], [], [p]);
        } else if (m.t === 'left') {
          var q = peersMap[m.id];
          if (q) { delete peersMap[m.id]; notify([], [q], []); }
        } else if (m.t === 'ev') {
          (handlers[m.topic] || []).forEach(function (cb) { try { cb({ data: m.data, peer: m.id }); } catch (e) { /* ошибка в обработчике игры */ } });
        }
      };
      ws.onerror = function () { if (!done) { done = true; rej(new Error('ws')); } };
      ws.onclose = function () {
        var gone = list().filter(function (p) { return !p.isMe; });
        peersMap = {}; if (myId) peersMap[myId] = mk(myId, myPres, true);
        if (gone.length) notify([], gone, []);
      };
    });
  }
  var api = {
    emit: function (topic, data) { send({ t: 'ev', topic: String(topic), data: data }); return Promise.resolve(); },
    on: function (topic, cb) { (handlers[topic] = handlers[topic] || []).push(cb); },
    presence: function (patch) {
      Object.assign(myPres, patch);
      if (peersMap[myId]) peersMap[myId].presence = Object.assign({}, myPres);
      send({ t: 'pres', p: patch });
      return Promise.resolve();
    },
    peers: function () { return list(); },
    onPeers: function (cb) {
      peerCbs.push(cb);
      setTimeout(function () { try { cb({ peers: list(), joined: list(), left: [], updated: [] }); } catch (e) { /* ошибка в обработчике игры */ } }, 0);
    }
  };
  window.claude = {
    use: function (name) {
      if (name !== 'room') return Promise.resolve(null);
      if (!ready) ready = connect().then(function () { return api; }).catch(function () { return null; });
      return ready;
    }
  };
})();
