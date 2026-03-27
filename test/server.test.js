import { describe, it, beforeEach } from 'node:test'
import assert from 'node:assert/strict'
import { createSignalingServer } from '../server.js'

function createFakeStorage(initial = new Map()) {
  const data = new Map(initial)
  return {
    load: async () => new Map(data),
    save: async (peers) => { data.clear(); for (const [k, v] of peers) data.set(k, v) },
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
      ws.emit('message', JSON.stringify({ type: 'join', peerId: 'alice', publicKey: 'pk-alice' }))

      assert.deepEqual(ws._sent, [{ type: 'joined', peers: [] }])
      assert.ok(storage._data.has('alice'))
      assert.equal(storage._data.get('alice').publicKey, 'pk-alice')
    })

    it('existing peer receives joined with other known peers as objects', async () => {
      storage = createFakeStorage(new Map([
        ['alice', { publicKey: 'pk-alice' }],
        ['bob', { publicKey: 'pk-bob' }]
      ]))
      wss = createFakeWss()
      server = await createSignalingServer({ storage, wss })

      const ws = createFakeWs()
      wss.simulateConnection(ws)
      ws.emit('message', JSON.stringify({ type: 'join', peerId: 'alice', publicKey: 'pk-alice' }))

      assert.deepEqual(ws._sent, [{ type: 'joined', peers: [{ peerId: 'bob', publicKey: 'pk-bob' }] }])
    })

    it('broadcasts peer_connected with publicKey to other online peers', async () => {
      const ws1 = createFakeWs()
      wss.simulateConnection(ws1)
      ws1.emit('message', JSON.stringify({ type: 'join', peerId: 'alice', publicKey: 'pk-alice' }))

      const ws2 = createFakeWs()
      wss.simulateConnection(ws2)
      ws2.emit('message', JSON.stringify({ type: 'join', peerId: 'bob', publicKey: 'pk-bob' }))

      assert.deepEqual(ws1._sent[1], { type: 'peer_connected', peerId: 'bob', publicKey: 'pk-bob' })
    })

    it('join without publicKey is silently discarded', () => {
      const ws = createFakeWs()
      wss.simulateConnection(ws)
      ws.emit('message', JSON.stringify({ type: 'join', peerId: 'alice' }))
      assert.deepEqual(ws._sent, [])
      assert.equal(server.getKnown().size, 0)
    })
  })

  describe('ws close', () => {
    it('broadcasts peer_disconnected but keeps peer in known', async () => {
      const ws1 = createFakeWs()
      wss.simulateConnection(ws1)
      ws1.emit('message', JSON.stringify({ type: 'join', peerId: 'alice', publicKey: 'pk-alice' }))

      const ws2 = createFakeWs()
      wss.simulateConnection(ws2)
      ws2.emit('message', JSON.stringify({ type: 'join', peerId: 'bob', publicKey: 'pk-bob' }))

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
      ws.emit('message', JSON.stringify({ type: 'join', peerId: 'alice', publicKey: 'pk-alice' }))
      ws._sent.length = 0

      ws.emit('message', JSON.stringify({
        type: 'register', peerId: 'alice', endpoint: { host: '1.2.3.4', port: 5000 }
      }))

      assert.deepEqual(ws._sent, [{ type: 'registered' }])
    })

    it('duplicate register updates endpoint', () => {
      const ws = createFakeWs()
      wss.simulateConnection(ws)
      ws.emit('message', JSON.stringify({ type: 'join', peerId: 'alice', publicKey: 'pk-alice' }))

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
      ws1.emit('message', JSON.stringify({ type: 'join', peerId: 'alice', publicKey: 'pk-alice' }))
      ws1.emit('message', JSON.stringify({
        type: 'register', peerId: 'alice', endpoint: { host: '1.2.3.4', port: 5000 }
      }))

      const ws2 = createFakeWs()
      wss.simulateConnection(ws2)
      ws2.emit('message', JSON.stringify({ type: 'join', peerId: 'bob', publicKey: 'pk-bob' }))
      ws2._sent.length = 0

      ws2.emit('message', JSON.stringify({
        type: 'request_connect', myId: 'bob', targetId: 'alice'
      }))

      assert.deepEqual(ws2._sent, [
        { type: 'peer_endpoint', peerId: 'alice', endpoint: { host: '1.2.3.4', port: 5000 }, publicKey: 'pk-alice' }
      ])
    })

    it('returns error when target is not online', () => {
      const ws = createFakeWs()
      wss.simulateConnection(ws)
      ws.emit('message', JSON.stringify({ type: 'join', peerId: 'alice', publicKey: 'pk-alice' }))
      ws._sent.length = 0

      ws.emit('message', JSON.stringify({
        type: 'request_connect', myId: 'alice', targetId: 'bob'
      }))

      assert.deepEqual(ws._sent, [
        { type: 'error', reason: 'peer_not_found' }
      ])
    })
  })

  describe('send/message', () => {
    it('delivers message to online target with fromPeerId derived from WS', () => {
      const ws1 = createFakeWs()
      wss.simulateConnection(ws1)
      ws1.emit('message', JSON.stringify({ type: 'join', peerId: 'alice', publicKey: 'pk-alice' }))

      const ws2 = createFakeWs()
      wss.simulateConnection(ws2)
      ws2.emit('message', JSON.stringify({ type: 'join', peerId: 'bob', publicKey: 'pk-bob' }))

      ws1._sent.length = 0
      ws2.emit('message', JSON.stringify({
        type: 'send', targetPeerId: 'alice', payload: 'aGVsbG8='
      }))

      assert.deepEqual(ws1._sent, [{ type: 'message', fromPeerId: 'bob', payload: 'aGVsbG8=' }])
    })

    it('silently discards send to offline target', () => {
      const ws = createFakeWs()
      wss.simulateConnection(ws)
      ws.emit('message', JSON.stringify({ type: 'join', peerId: 'alice', publicKey: 'pk-alice' }))
      ws._sent.length = 0

      ws.emit('message', JSON.stringify({
        type: 'send', targetPeerId: 'bob', payload: 'aGVsbG8='
      }))

      assert.deepEqual(ws._sent, [])
    })

    it('silently discards send when target WS is not OPEN', () => {
      const ws1 = createFakeWs()
      wss.simulateConnection(ws1)
      ws1.emit('message', JSON.stringify({ type: 'join', peerId: 'alice', publicKey: 'pk-alice' }))

      const ws2 = createFakeWs()
      wss.simulateConnection(ws2)
      ws2.emit('message', JSON.stringify({ type: 'join', peerId: 'bob', publicKey: 'pk-bob' }))

      // Simulate alice's WS being closed
      ws1.readyState = 3

      ws2.emit('message', JSON.stringify({
        type: 'send', targetPeerId: 'alice', payload: 'aGVsbG8='
      }))

      // alice should not receive anything (readyState != OPEN)
      assert.equal(ws1._sent.filter(m => m.type === 'message').length, 0)
    })

    it('send without prior join is silently discarded', () => {
      const ws = createFakeWs()
      wss.simulateConnection(ws)

      ws.emit('message', JSON.stringify({
        type: 'send', targetPeerId: 'alice', payload: 'aGVsbG8='
      }))

      assert.deepEqual(ws._sent, [])
    })

    it('identify is no longer accepted as valid type', () => {
      const ws = createFakeWs()
      wss.simulateConnection(ws)
      ws.emit('message', JSON.stringify({ type: 'identify', peerId: 'alice' }))
      assert.deepEqual(ws._sent, [])
    })

    it('relay is no longer accepted as valid type', () => {
      const ws = createFakeWs()
      wss.simulateConnection(ws)
      ws.emit('message', JSON.stringify({ type: 'relay', fromPeerId: 'alice', targetPeerId: 'bob', payload: 'x' }))
      assert.deepEqual(ws._sent, [])
    })
  })

  describe('message validation', () => {
    it('malformed JSON is silently discarded (no crash)', () => {
      const ws = createFakeWs()
      wss.simulateConnection(ws)
      ws.emit('message', 'not json {{{')
      assert.deepEqual(ws._sent, [])
    })

    it('message without type is silently discarded', () => {
      const ws = createFakeWs()
      wss.simulateConnection(ws)
      ws.emit('message', JSON.stringify({ peerId: 'alice' }))
      assert.deepEqual(ws._sent, [])
    })

    it('message with unknown type is silently discarded', () => {
      const ws = createFakeWs()
      wss.simulateConnection(ws)
      ws.emit('message', JSON.stringify({ type: 'explode', peerId: 'alice' }))
      assert.deepEqual(ws._sent, [])
    })

    it('join without peerId is silently discarded', () => {
      const ws = createFakeWs()
      wss.simulateConnection(ws)
      ws.emit('message', JSON.stringify({ type: 'join', publicKey: 'pk-x' }))
      assert.deepEqual(ws._sent, [])
      assert.equal(server.getKnown().size, 0)
    })

    it('register without peerId is silently discarded', () => {
      const ws = createFakeWs()
      wss.simulateConnection(ws)
      ws.emit('message', JSON.stringify({ type: 'register', endpoint: { host: '1.2.3.4', port: 5000 } }))
      assert.deepEqual(ws._sent, [])
    })

    it('register without endpoint is silently discarded', () => {
      const ws = createFakeWs()
      wss.simulateConnection(ws)
      ws.emit('message', JSON.stringify({ type: 'register', peerId: 'alice' }))
      assert.deepEqual(ws._sent, [])
    })

    it('request_connect without myId is silently discarded', () => {
      const ws = createFakeWs()
      wss.simulateConnection(ws)
      ws.emit('message', JSON.stringify({ type: 'request_connect', targetId: 'bob' }))
      assert.deepEqual(ws._sent, [])
    })

    it('request_connect without targetId is silently discarded', () => {
      const ws = createFakeWs()
      wss.simulateConnection(ws)
      ws.emit('message', JSON.stringify({ type: 'request_connect', myId: 'alice' }))
      assert.deepEqual(ws._sent, [])
    })

    it('send without targetPeerId is silently discarded', () => {
      const ws = createFakeWs()
      wss.simulateConnection(ws)
      ws.emit('message', JSON.stringify({ type: 'join', peerId: 'alice', publicKey: 'pk-alice' }))
      ws._sent.length = 0
      ws.emit('message', JSON.stringify({ type: 'send', payload: 'aGVsbG8=' }))
      assert.deepEqual(ws._sent, [])
    })

    it('send without payload is silently discarded', () => {
      const ws = createFakeWs()
      wss.simulateConnection(ws)
      ws.emit('message', JSON.stringify({ type: 'join', peerId: 'alice', publicKey: 'pk-alice' }))
      ws._sent.length = 0
      ws.emit('message', JSON.stringify({ type: 'send', targetPeerId: 'bob' }))
      assert.deepEqual(ws._sent, [])
    })
  })

  describe('lastSeen', () => {
    it('join sets lastSeen on the known entry', () => {
      const ws = createFakeWs()
      wss.simulateConnection(ws)
      const before = Date.now()
      ws.emit('message', JSON.stringify({ type: 'join', peerId: 'alice', publicKey: 'pk-alice' }))
      const after = Date.now()

      const entry = server.getKnown().get('alice')
      assert.ok(entry.lastSeen >= before && entry.lastSeen <= after)
    })

    it('rejoin updates lastSeen', async () => {
      storage = createFakeStorage(new Map([
        ['alice', { publicKey: 'pk-alice', lastSeen: 1000 }]
      ]))
      wss = createFakeWss()
      server = await createSignalingServer({ storage, wss })

      const ws = createFakeWs()
      wss.simulateConnection(ws)
      ws.emit('message', JSON.stringify({ type: 'join', peerId: 'alice', publicKey: 'pk-alice' }))

      const entry = server.getKnown().get('alice')
      assert.ok(entry.lastSeen > 1000)
    })
  })

  describe('cleanup', () => {
    it('removes peers older than ttl on cleanup', async () => {
      const now = Date.now()
      storage = createFakeStorage(new Map([
        ['old-peer', { publicKey: 'pk-old', lastSeen: now - 100000 }],
        ['new-peer', { publicKey: 'pk-new', lastSeen: now }]
      ]))
      wss = createFakeWss()
      server = await createSignalingServer({ storage, wss, cleanupTTL: 50000, cleanupInterval: 60000 })

      server.cleanup()

      assert.ok(!server.getKnown().has('old-peer'))
      assert.ok(server.getKnown().has('new-peer'))
    })

    it('cleanup saves to storage after removing peers', async () => {
      const now = Date.now()
      storage = createFakeStorage(new Map([
        ['old-peer', { publicKey: 'pk-old', lastSeen: now - 100000 }],
        ['new-peer', { publicKey: 'pk-new', lastSeen: now }]
      ]))
      wss = createFakeWss()
      server = await createSignalingServer({ storage, wss, cleanupTTL: 50000, cleanupInterval: 60000 })

      server.cleanup()

      assert.ok(!storage._data.has('old-peer'))
      assert.ok(storage._data.has('new-peer'))
    })

    it('cleanup does nothing when all peers are recent', async () => {
      const now = Date.now()
      storage = createFakeStorage(new Map([
        ['alice', { publicKey: 'pk-alice', lastSeen: now }]
      ]))
      wss = createFakeWss()
      server = await createSignalingServer({ storage, wss, cleanupTTL: 50000, cleanupInterval: 60000 })

      server.cleanup()

      assert.ok(server.getKnown().has('alice'))
    })
  })

  describe('joined sample limit', () => {
    it('joined returns at most maxPeers peers', async () => {
      const entries = new Map()
      for (let i = 0; i < 60; i++) {
        entries.set(`peer-${i}`, { publicKey: `pk-${i}`, lastSeen: Date.now() - i * 1000 })
      }
      storage = createFakeStorage(entries)
      wss = createFakeWss()
      server = await createSignalingServer({ storage, wss, maxPeers: 10 })

      const ws = createFakeWs()
      wss.simulateConnection(ws)
      ws.emit('message', JSON.stringify({ type: 'join', peerId: 'new-peer', publicKey: 'pk-new' }))

      const joined = ws._sent[0]
      assert.equal(joined.peers.length, 10)
    })

    it('joined prioritizes peers with most recent lastSeen', async () => {
      const entries = new Map([
        ['old', { publicKey: 'pk-old', lastSeen: 1000 }],
        ['mid', { publicKey: 'pk-mid', lastSeen: 5000 }],
        ['new', { publicKey: 'pk-new', lastSeen: 9000 }]
      ])
      storage = createFakeStorage(entries)
      wss = createFakeWss()
      server = await createSignalingServer({ storage, wss, maxPeers: 2 })

      const ws = createFakeWs()
      wss.simulateConnection(ws)
      ws.emit('message', JSON.stringify({ type: 'join', peerId: 'joiner', publicKey: 'pk-joiner' }))

      const joined = ws._sent[0]
      const peerIds = joined.peers.map(p => p.peerId)
      assert.equal(joined.peers.length, 2)
      assert.ok(peerIds.includes('new'))
      assert.ok(peerIds.includes('mid'))
      assert.ok(!peerIds.includes('old'))
    })

    it('joined returns all when fewer than maxPeers', async () => {
      storage = createFakeStorage(new Map([
        ['alice', { publicKey: 'pk-alice', lastSeen: 1000 }]
      ]))
      wss = createFakeWss()
      server = await createSignalingServer({ storage, wss, maxPeers: 50 })

      const ws = createFakeWs()
      wss.simulateConnection(ws)
      ws.emit('message', JSON.stringify({ type: 'join', peerId: 'bob', publicKey: 'pk-bob' }))

      const joined = ws._sent[0]
      assert.equal(joined.peers.length, 1)
      assert.equal(joined.peers[0].peerId, 'alice')
    })

    it('joined excludes the joining peer from the sample', async () => {
      const entries = new Map([
        ['alice', { publicKey: 'pk-alice', lastSeen: 9000 }],
        ['bob', { publicKey: 'pk-bob', lastSeen: 8000 }]
      ])
      storage = createFakeStorage(entries)
      wss = createFakeWss()
      server = await createSignalingServer({ storage, wss, maxPeers: 50 })

      const ws = createFakeWs()
      wss.simulateConnection(ws)
      ws.emit('message', JSON.stringify({ type: 'join', peerId: 'alice', publicKey: 'pk-alice' }))

      const joined = ws._sent[0]
      const peerIds = joined.peers.map(p => p.peerId)
      assert.ok(!peerIds.includes('alice'))
      assert.ok(peerIds.includes('bob'))
    })

    it('defaults to 50 maxPeers when not configured', async () => {
      const entries = new Map()
      for (let i = 0; i < 60; i++) {
        entries.set(`peer-${i}`, { publicKey: `pk-${i}`, lastSeen: Date.now() - i * 1000 })
      }
      storage = createFakeStorage(entries)
      wss = createFakeWss()
      server = await createSignalingServer({ storage, wss })

      const ws = createFakeWs()
      wss.simulateConnection(ws)
      ws.emit('message', JSON.stringify({ type: 'join', peerId: 'new-peer', publicKey: 'pk-new' }))

      const joined = ws._sent[0]
      assert.equal(joined.peers.length, 50)
    })
  })

  describe('state consistency', () => {
    it('online contains peer after join', () => {
      const ws = createFakeWs()
      wss.simulateConnection(ws)
      ws.emit('message', JSON.stringify({ type: 'join', peerId: 'alice', publicKey: 'pk-alice' }))

      assert.ok(server.getOnline().has('alice'))
      assert.equal(server.getOnline().get('alice').ws, ws)
    })

    it('online removes peer after close', () => {
      const ws = createFakeWs()
      wss.simulateConnection(ws)
      ws.emit('message', JSON.stringify({ type: 'join', peerId: 'alice', publicKey: 'pk-alice' }))
      ws.emit('close')

      assert.ok(!server.getOnline().has('alice'))
      assert.ok(server.getKnown().has('alice'))
    })

    it('reconnect updates online entry', () => {
      const ws1 = createFakeWs()
      wss.simulateConnection(ws1)
      ws1.emit('message', JSON.stringify({ type: 'join', peerId: 'alice', publicKey: 'pk-alice' }))
      ws1.emit('close')

      const ws2 = createFakeWs()
      wss.simulateConnection(ws2)
      ws2.emit('message', JSON.stringify({ type: 'join', peerId: 'alice', publicKey: 'pk-alice' }))

      assert.ok(server.getOnline().has('alice'))
      assert.equal(server.getOnline().get('alice').ws, ws2)
    })
  })

  describe('backward compatible migration', () => {
    it('old Set format (string[]) loads with null publicKey and lastSeen', async () => {
      // Simulating old format by providing entries without lastSeen
      storage = createFakeStorage(new Map([
        ['alice', { publicKey: null }]
      ]))
      wss = createFakeWss()
      server = await createSignalingServer({ storage, wss })

      const known = server.getKnown()
      assert.ok(known.has('alice'))
      assert.equal(known.get('alice').publicKey, null)
    })
  })

  describe('restart persistence', () => {
    it('loads known peers from storage on startup and returns them on join', async () => {
      storage = createFakeStorage(new Map([
        ['alice', { publicKey: 'pk-alice' }],
        ['bob', { publicKey: 'pk-bob' }]
      ]))
      wss = createFakeWss()
      server = await createSignalingServer({ storage, wss })

      const ws = createFakeWs()
      wss.simulateConnection(ws)
      ws.emit('message', JSON.stringify({ type: 'join', peerId: 'charlie', publicKey: 'pk-charlie' }))

      const joined = ws._sent[0]
      assert.equal(joined.type, 'joined')
      assert.equal(joined.peers.length, 2)
      const peerIds = joined.peers.map(p => p.peerId)
      assert.ok(peerIds.includes('alice'))
      assert.ok(peerIds.includes('bob'))
      assert.ok(!peerIds.includes('charlie'))
    })
  })
})
