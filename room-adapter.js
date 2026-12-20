// Funkforge room adapter: conecta la interfaz del juego con el relay WebSocket.
(function () {
  'use strict';

  const SERVER_URL = 'wss://funnkforge-servers1.onrender.com/ws';
  const VALID_ROOM = /^(lobby|ff[a-z0-9]{5}|q[a-z0-9]{2,40})$/;
  const OPEN = 1;

  class RoomChannel {
    constructor(roomName) {
      this.roomName = roomName;
      this.socket = null;
      this.id = null;
      this.joined = false;
      this.stopped = false;
      this.retryCount = 0;
      this.retryTimer = null;
      this.readyTimer = null;
      this.lastError = null;
      this.peerList = [];
      this.presenceData = null;
      this.peerCallbacks = new Set();
      this.connectionCallbacks = new Set();
      this.eventCallbacks = new Map();

      this.ready = new Promise((resolve, reject) => {
        this.resolveReady = resolve;
        this.rejectReady = reject;
      });

      this.readyTimer = setTimeout(() => {
        if (this.joined || this.stopped) return;
        this.stopped = true;
        if (this.rejectReady) this.rejectReady(new Error('No se pudo conectar con el servidor.'));
        this.resolveReady = null;
        this.rejectReady = null;
        if (this.socket) {
          try { this.socket.close(); } catch (_) {}
        }
      }, 90000);

      this.connect();
    }

    connect() {
      if (this.stopped) return;

      let socket;
      try {
        socket = new WebSocket(SERVER_URL);
      } catch (error) {
        this.lastError = error;
        this.scheduleReconnect();
        return;
      }

      this.socket = socket;
      this.notifyConnection();

      socket.addEventListener('open', () => {
        if (this.socket !== socket || this.stopped) return;
        try {
          socket.send(JSON.stringify({ type: 'join', room: this.roomName }));
        } catch (error) {
          this.lastError = error;
          try { socket.close(); } catch (_) {}
        }
      });

      socket.addEventListener('message', (event) => {
        if (this.socket !== socket || this.stopped) return;

        let message;
        try { message = JSON.parse(event.data); } catch (_) { return; }

        if (message.type === 'joined') {
          this.id = message.id;
          this.joined = true;
          this.retryCount = 0;
          clearTimeout(this.readyTimer);
          if (this.presenceData !== null) {
            this.sendRaw({ type: 'presence', data: this.presenceData });
          }
          if (this.resolveReady) {
            this.resolveReady(this);
            this.resolveReady = null;
            this.rejectReady = null;
          }
          this.notifyConnection();
          return;
        }

        if (message.type === 'peers' && Array.isArray(message.peers)) {
          this.peerList = message.peers;
          this.notifyPeers();
          return;
        }

        if (message.type === 'event' && typeof message.event === 'string') {
          const callbacks = this.eventCallbacks.get(message.event);
          if (!callbacks) return;
          const packet = { data: message.data, peer: message.peer || null, isMe: false };
          for (const callback of [...callbacks]) {
            try { callback(packet); } catch (error) { console.error(error); }
          }
          return;
        }

        if (message.type === 'error') {
          this.lastError = new Error(message.message || 'El servidor rechazó la conexión.');
          if (!this.joined) {
            clearTimeout(this.readyTimer);
            this.stopped = true;
            if (this.rejectReady) this.rejectReady(this.lastError);
            this.rejectReady = null;
            this.resolveReady = null;
            try { socket.close(); } catch (_) {}
          }
        }
      });

      socket.addEventListener('close', () => {
        if (this.socket !== socket) return;
        this.joined = false;
        this.id = null;
        this.peerList = [];
        this.notifyPeers();
        this.notifyConnection();
        if (!this.stopped) this.scheduleReconnect();
      });

      socket.addEventListener('error', (error) => {
        this.lastError = error instanceof Error ? error : new Error('Error de WebSocket.');
      });
    }

    scheduleReconnect() {
      if (this.stopped || this.retryTimer) return;
      const delay = Math.min(10000, 500 * Math.pow(2, this.retryCount));
      this.retryCount = Math.min(this.retryCount + 1, 5);
      this.retryTimer = setTimeout(() => {
        this.retryTimer = null;
        this.connect();
      }, delay);
    }

    sendRaw(message) {
      if (!this.socket || this.socket.readyState !== OPEN) return false;
      try {
        this.socket.send(JSON.stringify(message));
        return true;
      } catch (_) {
        return false;
      }
    }

    connected() {
      return !!(this.joined && this.socket && this.socket.readyState === OPEN);
    }

    peers() {
      return this.peerList.map((item) => ({
        peer: item.peer,
        presence: item.presence || {},
        isMe: item.peer === this.id,
        sameTab: item.peer === this.id
      }));
    }

    onPeers(callback) {
      if (typeof callback !== 'function') return () => {};
      this.peerCallbacks.add(callback);
      try { callback(this.peers()); } catch (error) { console.error(error); }
      return () => this.peerCallbacks.delete(callback);
    }

    onConnection(callback) {
      if (typeof callback !== 'function') return () => {};
      this.connectionCallbacks.add(callback);
      try { callback(this.connected()); } catch (error) { console.error(error); }
      return () => this.connectionCallbacks.delete(callback);
    }

    on(eventName, callback) {
      if (typeof callback !== 'function') return () => {};
      if (!this.eventCallbacks.has(eventName)) this.eventCallbacks.set(eventName, new Set());
      const callbacks = this.eventCallbacks.get(eventName);
      callbacks.add(callback);
      return () => {
        callbacks.delete(callback);
        if (!callbacks.size) this.eventCallbacks.delete(eventName);
      };
    }

    presence(data) {
      this.presenceData = data && typeof data === 'object' ? data : {};
      if (!this.joined) return Promise.resolve();
      if (!this.sendRaw({ type: 'presence', data: this.presenceData })) {
        return Promise.reject(new Error('No hay conexión con el servidor.'));
      }
      return Promise.resolve();
    }

    emit(eventName, data) {
      if (!this.connected()) {
        return Promise.reject(new Error('No hay conexión con el servidor.'));
      }
      if (!this.sendRaw({ type: 'emit', event: eventName, data: data })) {
        return Promise.reject(new Error('No se pudo enviar el mensaje.'));
      }
      return Promise.resolve();
    }

    join(roomName) {
      if (!VALID_ROOM.test(String(roomName))) {
        return Promise.reject(new Error('Código de sala no válido.'));
      }
      const channel = new RoomChannel(String(roomName));
      return channel.ready;
    }

    leave() {
      this.stopped = true;
      clearTimeout(this.readyTimer);
      clearTimeout(this.retryTimer);
      this.joined = false;
      this.notifyConnection();

      const socket = this.socket;
      if (!socket || socket.readyState === WebSocket.CLOSED) return Promise.resolve();

      return new Promise((resolve) => {
        let finished = false;
        const done = () => {
          if (finished) return;
          finished = true;
          resolve();
        };
        socket.addEventListener('close', done, { once: true });
        try { socket.close(1000, 'left room'); } catch (_) { done(); }
        setTimeout(done, 1000);
      });
    }

    notifyPeers() {
      const current = this.peers();
      for (const callback of [...this.peerCallbacks]) {
        try { callback(current); } catch (error) { console.error(error); }
      }
    }

    notifyConnection() {
      const state = this.connected();
      for (const callback of [...this.connectionCallbacks]) {
        try { callback(state); } catch (error) { console.error(error); }
      }
    }
  }

  let lobby = null;
  const api = window.claude && typeof window.claude === 'object' ? window.claude : {};
  const previousUse = typeof api.use === 'function' ? api.use.bind(api) : null;

  api.use = async function (name) {
    if (name !== 'room') return previousUse ? previousUse(name) : null;
    if (!lobby || lobby.stopped) lobby = new RoomChannel('lobby');
    await lobby.ready;
    return lobby;
  };

  window.claude = api;
})();
