import { describe, it, beforeEach } from 'node:test'
import assert from 'node:assert/strict'
import { createSignalingServer } from '../server.js'

function createFakeStorage(initial = []) {
  const data = new Set(initial)
  return {
    load: async () => new Set(data),
    save: async (peers) => { data.clear(); for (const p of peers) data.add(p) },
    _data: data
  }
}

function createFakeWss() {
  const connections = []
  return {
    on(event, handler) {
      if (event === 'connection') this._onConnection = handler
    },
    simulateConnection(ws) {
      connections.push(ws)
      if (this._onConnection) this._onConnection(ws)
    },
    clients: { [Symbol.iterator]: () => connections[Symbol.iterator]() },
    _connections: connections
  }
}

function createFakeWs() {
  const sent = []
  const handlers = {}
  return {
    send(data) { sent.push(JSON.parse(data)) },
    on(event, handler) {
      handlers[event] = handlers[event] || []
      handlers[event].push(handler)
    },
    emit(event, data) {
      for (const h of (handlers[event] || [])) h(data)
    },
    readyState: 1,
    OPEN: 1,
    _sent: sent
  }
}

describe('signaling server', () => {
  let storage, wss, server

  beforeEach(async () => {
    storage = createFakeStorage()
    wss = createFakeWss()
    server = await createSignalingServer({ storage, wss })
  })

  describe('join', () => {
    it('new peer receives joined with empty list and is persisted', async () => {
      const ws = createFakeWs()
      wss.simulateConnection(ws)
      ws.emit('message', JSON.stringify({ type: 'join', peerId: 'alice' }))

      assert.deepEqual(ws._sent, [{ type: 'joined', peers: [] }])
      assert.ok(storage._data.has('alice'))
    })

    it('existing peer receives joined with other known peers', async () => {
      storage = createFakeStorage(['alice', 'bob'])
      wss = createFakeWss()
      server = await createSignalingServer({ storage, wss })

      const ws = createFakeWs()
      wss.simulateConnection(ws)
      ws.emit('message', JSON.stringify({ type: 'join', peerId: 'alice' }))

      assert.deepEqual(ws._sent, [{ type: 'joined', peers: ['bob'] }])
    })

    it('broadcasts peer_connected to other online peers', async () => {
      const ws1 = createFakeWs()
      wss.simulateConnection(ws1)
      ws1.emit('message', JSON.stringify({ type: 'join', peerId: 'alice' }))

      const ws2 = createFakeWs()
      wss.simulateConnection(ws2)
      ws2.emit('message', JSON.stringify({ type: 'join', peerId: 'bob' }))

      assert.deepEqual(ws1._sent[1], { type: 'peer_connected', peerId: 'bob' })
    })
  })

  describe('ws close', () => {
    it('broadcasts peer_disconnected but keeps peer in known', async () => {
      const ws1 = createFakeWs()
      wss.simulateConnection(ws1)
      ws1.emit('message', JSON.stringify({ type: 'join', peerId: 'alice' }))

      const ws2 = createFakeWs()
      wss.simulateConnection(ws2)
      ws2.emit('message', JSON.stringify({ type: 'join', peerId: 'bob' }))

      ws1._sent.length = 0
      ws2.emit('close')

      assert.deepEqual(ws1._sent, [{ type: 'peer_disconnected', peerId: 'bob' }])
      assert.ok(storage._data.has('bob'))
    })
  })

  describe('register', () => {
    it('saves endpoint and responds registered', () => {
      const ws = createFakeWs()
      wss.simulateConnection(ws)
      ws.emit('message', JSON.stringify({ type: 'join', peerId: 'alice' }))
      ws._sent.length = 0

      ws.emit('message', JSON.stringify({
        type: 'register', peerId: 'alice', endpoint: { host: '1.2.3.4', port: 5000 }
      }))

      assert.deepEqual(ws._sent, [{ type: 'registered' }])
    })

    it('duplicate register updates endpoint', () => {
      const ws = createFakeWs()
      wss.simulateConnection(ws)
      ws.emit('message', JSON.stringify({ type: 'join', peerId: 'alice' }))

      ws.emit('message', JSON.stringify({
        type: 'register', peerId: 'alice', endpoint: { host: '1.2.3.4', port: 5000 }
      }))
      ws.emit('message', JSON.stringify({
        type: 'register', peerId: 'alice', endpoint: { host: '5.6.7.8', port: 6000 }
      }))

      const entry = server.getOnline().get('alice')
      assert.deepEqual(entry.endpoint, { host: '5.6.7.8', port: 6000 })
    })
  })

  describe('request_connect', () => {
    it('returns peer_endpoint of online target', () => {
      const ws1 = createFakeWs()
      wss.simulateConnection(ws1)
      ws1.emit('message', JSON.stringify({ type: 'join', peerId: 'alice' }))
      ws1.emit('message', JSON.stringify({
        type: 'register', peerId: 'alice', endpoint: { host: '1.2.3.4', port: 5000 }
      }))

      const ws2 = createFakeWs()
      wss.simulateConnection(ws2)
      ws2.emit('message', JSON.stringify({ type: 'join', peerId: 'bob' }))
      ws2._sent.length = 0

      ws2.emit('message', JSON.stringify({
        type: 'request_connect', myId: 'bob', targetId: 'alice'
      }))

      assert.deepEqual(ws2._sent, [
        { type: 'peer_endpoint', endpoint: { host: '1.2.3.4', port: 5000 } }
      ])
    })

    it('returns error when target is not online', () => {
      const ws = createFakeWs()
      wss.simulateConnection(ws)
      ws.emit('message', JSON.stringify({ type: 'join', peerId: 'alice' }))
      ws._sent.length = 0

      ws.emit('message', JSON.stringify({
        type: 'request_connect', myId: 'alice', targetId: 'bob'
      }))

      assert.deepEqual(ws._sent, [
        { type: 'error', reason: 'peer not online' }
      ])
    })
  })

  describe('relay', () => {
    it('forwards payload to identified target', () => {
      const ws1 = createFakeWs()
      wss.simulateConnection(ws1)
      ws1.emit('message', JSON.stringify({ type: 'identify', peerId: 'alice' }))

      const ws2 = createFakeWs()
      wss.simulateConnection(ws2)
      ws2.emit('message', JSON.stringify({ type: 'identify', peerId: 'bob' }))

      ws1._sent.length = 0
      ws2.emit('message', JSON.stringify({
        type: 'relay', fromPeerId: 'bob', targetPeerId: 'alice', payload: 'aGVsbG8='
      }))

      assert.deepEqual(ws1._sent, [{ type: 'data', payload: 'aGVsbG8=' }])
    })

    it('silently discards relay to offline target', () => {
      const ws = createFakeWs()
      wss.simulateConnection(ws)
      ws.emit('message', JSON.stringify({ type: 'identify', peerId: 'alice' }))

      // should not throw
      ws.emit('message', JSON.stringify({
        type: 'relay', fromPeerId: 'alice', targetPeerId: 'bob', payload: 'aGVsbG8='
      }))
    })
  })

  describe('restart persistence', () => {
    it('loads known peers from storage on startup and returns them on join', async () => {
      storage = createFakeStorage(['alice', 'bob'])
      wss = createFakeWss()
      server = await createSignalingServer({ storage, wss })

      const ws = createFakeWs()
      wss.simulateConnection(ws)
      ws.emit('message', JSON.stringify({ type: 'join', peerId: 'charlie' }))

      const joined = ws._sent[0]
      assert.equal(joined.type, 'joined')
      assert.ok(joined.peers.includes('alice'))
      assert.ok(joined.peers.includes('bob'))
      assert.ok(!joined.peers.includes('charlie'))
    })
  })
})
