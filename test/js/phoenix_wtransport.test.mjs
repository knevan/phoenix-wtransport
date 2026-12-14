import test from "node:test"
import assert from "node:assert/strict"
import WebTransportTransport, {stats as compatStats} from "../../assets/js/phoenix_wtransport.js"

function makeDeferred(){
  let resolve, reject
  const promise = new Promise((res, rej) => {
    resolve = res
    reject = rej
  })
  return {promise, resolve, reject}
}

function makeMemoryStorage(initial = {}){
  const map = new Map(Object.entries(initial))
  return {
    getItem(k){ return map.has(k) ? map.get(k) : null },
    setItem(k, v){ map.set(k, String(v)) },
    removeItem(k){ map.delete(k) }
  }
}

function makeFakeStream(){
  const writes = []
  let closed = false
  return {
    writes,
    get isClosed(){ return closed },
    writable: {
      getWriter(){
        return {
          async write(chunk){
            writes.push(chunk)
          }
        }
      },
      async close(){
        closed = true
      }
    },
    readable: {}
  }
}

function makeMockWebTransportClass(setupFn){
  const instances = []
  class MockWebTransport {
    constructor(url, options){
      this.url = url
      this.options = options
      this.readyDeferred = makeDeferred()
      this.closedDeferred = makeDeferred()
      this.ready = this.readyDeferred.promise
      this.closed = this.closedDeferred.promise
      this.bidiStreams = []
      this.uniStreams = []
      this.closeCalls = []
      this.incomingUnidirectionalStreams = {
        getReader: () => {
          let index = 0
          return {
            read: async () => {
              if(index < this.uniStreams.length){
                return {value: this.uniStreams[index++], done: false}
              }
              await new Promise(() => {})
              return {done: true}
            }
          }
        }
      }
      instances.push(this)
      if(setupFn){ setupFn(this) }
    }

    createBidirectionalStream(){
      if(this._bidiFactory){
        return this._bidiFactory()
      }
      const stream = makeFakeStream()
      this.bidiStreams.push(stream)
      return Promise.resolve(stream)
    }

    close(info){
      this.closeCalls.push(info)
      this.closedDeferred.resolve(info || {closeCode: 0, reason: ""})
    }
  }
  MockWebTransport.instances = instances
  return MockWebTransport
}

function makeMockWebSocketClass(){
  const instances = []
  class MockWebSocket {
    constructor(url, protocols){
      this.url = url
      this.protocols = protocols
      this.binaryType = "blob"
      this.readyState = 0
      this.sent = []
      this.closeCalls = []
      this.onopen = () => {}
      this.onerror = () => {}
      this.onmessage = () => {}
      this.onclose = () => {}
      instances.push(this)
    }

    send(data){
      this.sent.push(data)
    }

    close(code, reason){
      this.closeCalls.push({code, reason})
      this.readyState = 3
      this.onclose({code: code ?? 1005, reason: reason || "", wasClean: true})
    }

    triggerOpen(){
      this.readyState = 1
      this.onopen()
    }

    triggerMessage(data){
      this.onmessage({data})
    }

    triggerError(err){
      this.onerror(err)
    }

    triggerClose(event){
      this.readyState = 3
      this.onclose(event)
    }
  }
  MockWebSocket.instances = instances
  return MockWebSocket
}

function decodeFrame(bytes){
  const len = ((bytes[0] << 24) >>> 0) + (bytes[1] << 16) + (bytes[2] << 8) + bytes[3]
  const type = bytes[4]
  const payload = bytes.subarray(5, 4 + len)
  return {len, type, payload}
}

function encodeServerLane(lane, frames){
  const parts = []
  const laneBuf = new Uint8Array(4)
  new DataView(laneBuf.buffer).setUint32(0, lane)
  parts.push(laneBuf)
  for(const {type, payload} of frames){
    const payloadBytes = typeof payload === "string" ? new TextEncoder().encode(payload) : payload
    const header = new Uint8Array(5)
    new DataView(header.buffer).setUint32(0, payloadBytes.length + 1)
    header[4] = type
    parts.push(header, payloadBytes)
  }
  const total = parts.reduce((sum, p) => sum + p.length, 0)
  const out = new Uint8Array(total)
  let offset = 0
  for(const p of parts){
    out.set(p, offset)
    offset += p.length
  }
  return out
}

function makeReadableFromChunks(chunks){
  let idx = 0
  return {
    getReader(){
      return {
        async read(){
          if(idx < chunks.length){
            return {value: chunks[idx++], done: false}
          }
          return {done: true}
        }
      }
    }
  }
}

const flushMicrotasks = () => new Promise(resolve => setTimeout(resolve, 10))

test("preserves wsEndpoint query params and protocols while deriving wtUrl with wt_auth=1", async () => {
  const MockWT = makeMockWebTransportClass(wt => {
    wt.readyDeferred.resolve()
  })
  const MockWS = makeMockWebSocketClass()
  const authToken = "base64url.bearer.phx.c2VjcmV0"
  const protocols = ["phoenix", authToken]

  const Transport = WebTransportTransport.configure({
    wtUrl: "https://quic.example.com:4433",
    certHash: "aa:bb:cc:dd",
    WebTransport: MockWT,
    WebSocket: MockWS,
    storage: makeMemoryStorage(),
    supportsServerCertificateHashes: true
  })

  const wsEndpoint = "wss://app.example.com/live/websocket?_csrf_token=tok123&vsn=2.0.0&custom=1"
  const conn = new Transport(wsEndpoint, protocols)
  let opened = 0
  conn.onopen = () => { opened += 1 }

  await flushMicrotasks()

  assert.equal(opened, 1)
  assert.equal(conn.readyState, 1)
  assert.equal(conn.mode, "webtransport")
  assert.equal(conn.wsUrl, wsEndpoint)
  assert.equal(
    conn.wtUrl,
    "https://quic.example.com:4433/live/webtransport?_csrf_token=tok123&vsn=2.0.0&custom=1&wt_auth=1"
  )

  const wt = MockWT.instances[0]
  assert.deepEqual(Array.from(wt.options.serverCertificateHashes[0].value), [0xaa, 0xbb, 0xcc, 0xdd])
  assert.equal(wt.bidiStreams.length, 1)
  assert.equal(wt.bidiStreams[0].writes.length, 1)

  const authFrame = decodeFrame(wt.bidiStreams[0].writes[0])
  assert.equal(authFrame.type, 2)
  assert.equal(new TextDecoder().decode(authFrame.payload), authToken)
  assert.equal(MockWS.instances.length, 0)
})

test("close() while ready or createBidirectionalStream() is pending never emits onopen or falls back", async () => {
  const bidiDeferred = makeDeferred()
  const MockWT = makeMockWebTransportClass(wt => {
    wt._bidiFactory = () => bidiDeferred.promise
  })
  const MockWS = makeMockWebSocketClass()
  let fallbackCalled = false

  const Transport = WebTransportTransport.configure({
    wtUrl: "https://localhost:4433/live/webtransport",
    WebTransport: MockWT,
    WebSocket: MockWS,
    storage: makeMemoryStorage(),
    onFallback: () => { fallbackCalled = true }
  })

  const conn = new Transport("wss://localhost/live/websocket?vsn=2.0.0")
  let openCalls = 0
  let errorCalls = 0
  const closeEvents = []
  conn.onopen = () => { openCalls += 1 }
  conn.onerror = () => { errorCalls += 1 }
  conn.onclose = ev => { closeEvents.push(ev) }

  // Ready resolves, now createBidirectionalStream is pending.
  const wt = MockWT.instances[0]
  wt.readyDeferred.resolve()
  await flushMicrotasks()

  // Client calls close() before createBidirectionalStream resolves.
  conn.close(1000, "user navigated away")
  assert.equal(conn.readyState, 2)

  // Now the in-flight bidirectional stream resolves late.
  const lateStream = makeFakeStream()
  bidiDeferred.resolve(lateStream)
  await flushMicrotasks()

  assert.equal(openCalls, 0)
  assert.equal(errorCalls, 0)
  assert.equal(fallbackCalled, false)
  assert.equal(MockWS.instances.length, 0)
  assert.equal(lateStream.isClosed, true)
  assert.equal(conn.readyState, 3)
  assert.equal(closeEvents.length, 1)
})

test("close() while pre-join auth frame write is pending aborts before OPEN", async () => {
  const authWriteDeferred = makeDeferred()
  const MockWT = makeMockWebTransportClass(wt => {
    wt._bidiFactory = async () => {
      const stream = {
        writable: {
          getWriter(){
            return { write: () => authWriteDeferred.promise }
          },
          close: async () => {}
        }
      }
      wt.bidiStreams.push(stream)
      return stream
    }
    wt.readyDeferred.resolve()
  })
  const MockWS = makeMockWebSocketClass()

  const Transport = WebTransportTransport.configure({
    wtUrl: "https://localhost:4433/live/webtransport",
    WebTransport: MockWT,
    WebSocket: MockWS,
    storage: makeMemoryStorage()
  })

  const conn = new Transport("wss://localhost/live/websocket", ["phoenix", "base64url.bearer.phx.dG9r"])
  let openCalls = 0
  conn.onopen = () => { openCalls += 1 }

  await flushMicrotasks()
  conn.close(1000, "aborted during auth write")
  authWriteDeferred.resolve()
  await flushMicrotasks()

  assert.equal(openCalls, 0)
  assert.equal(MockWS.instances.length, 0)
  assert.equal(conn.readyState, 3)
})

test("ready rejection pre-OPEN falls back silently, while post-OPEN close surfaces onclose", async () => {
  const MockWT = makeMockWebTransportClass()
  const MockWS = makeMockWebSocketClass()
  const storage = makeMemoryStorage()

  const Transport = WebTransportTransport.configure({
    wtUrl: "https://localhost:4433/live/webtransport",
    handshakeTimeoutMs: 5000,
    WebTransport: MockWT,
    WebSocket: MockWS,
    storage
  })

  // 1) Pre-OPEN rejection -> silent fallback
  const conn1 = new Transport("wss://localhost/live/websocket")
  let errors1 = 0
  let closes1 = 0
  conn1.onerror = () => { errors1 += 1 }
  conn1.onclose = () => { closes1 += 1 }

  MockWT.instances[0].readyDeferred.reject(new Error("UDP blocked"))
  await flushMicrotasks()

  assert.equal(errors1, 0)
  assert.equal(closes1, 0)
  assert.equal(conn1.mode, "websocket")
  assert.equal(MockWS.instances.length, 1)

  // 2) Post-OPEN close -> normal onclose (no fallback)
  storage.removeItem("wt:cooldown_until")
  const conn2 = new Transport("wss://localhost/live/websocket")
  const closeEvents2 = []
  conn2.onclose = ev => closeEvents2.push(ev)

  MockWT.instances[1].readyDeferred.resolve()
  await flushMicrotasks()
  assert.equal(conn2.readyState, 1)

  MockWT.instances[1].closedDeferred.resolve({closeCode: 1001, reason: "disconnected"})
  await flushMicrotasks()

  assert.equal(conn2.readyState, 3)
  assert.equal(MockWS.instances.length, 1)
  assert.deepEqual(closeEvents2, [{code: 1001, reason: "disconnected", wasClean: true}])
})

test("falls back to primary control stream if secondary upload stream cannot be opened", async () => {
  let bidiCount = 0
  const MockWT = makeMockWebTransportClass(wt => {
    wt._bidiFactory = () => {
      bidiCount += 1
      if(bidiCount === 1){
        const s = makeFakeStream()
        wt.bidiStreams.push(s)
        return Promise.resolve(s)
      }
      return Promise.reject(new Error("stream limit reached"))
    }
    wt.readyDeferred.resolve()
  })
  const MockWS = makeMockWebSocketClass()

  const Transport = WebTransportTransport.configure({
    wtUrl: "https://localhost:4433/live/webtransport",
    uploadStreamThreshold: 64,
    WebTransport: MockWT,
    WebSocket: MockWS,
    storage: makeMemoryStorage()
  })

  const conn = new Transport("wss://localhost/live/websocket")
  await flushMicrotasks()

  const payload = new Uint8Array(128).fill(42)
  conn.send(payload.buffer)
  await flushMicrotasks()

  const wt = MockWT.instances[0]
  assert.equal(wt.bidiStreams.length, 1)
  assert.equal(wt.bidiStreams[0].writes.length, 1)
  const frame = decodeFrame(wt.bidiStreams[0].writes[0])
  assert.equal(frame.type, 1)
  assert.equal(frame.payload.length, 128)
})

test("close() while transport.ready is still pending aborts cleanly without fallback", async () => {
  const MockWT = makeMockWebTransportClass()
  const MockWS = makeMockWebSocketClass()

  const Transport = WebTransportTransport.configure({
    wtUrl: "https://localhost:4433/live/webtransport",
    WebTransport: MockWT,
    WebSocket: MockWS,
    storage: makeMemoryStorage()
  })

  const conn = new Transport("wss://localhost/live/websocket?vsn=2.0.0")
  let openCalls = 0
  let errorCalls = 0
  conn.onopen = () => { openCalls += 1 }
  conn.onerror = () => { errorCalls += 1 }

  conn.close(1000, "cancelled")
  MockWT.instances[0].readyDeferred.resolve()
  await flushMicrotasks()

  assert.equal(openCalls, 0)
  assert.equal(errorCalls, 0)
  assert.equal(MockWS.instances.length, 0)
  assert.equal(conn.readyState, 3)
})

test("silent fallback on handshake timeout records cooldown and preserves protocols/binaryType for WS -> LongPoll", async () => {
  const MockWT = makeMockWebTransportClass()
  const MockWS = makeMockWebSocketClass()
  const storage = makeMemoryStorage()
  const fallbacks = []
  const protocols = ["phoenix", "base64url.bearer.phx.dG9r"]

  const Transport = WebTransportTransport.configure({
    wtUrl: "https://localhost:4433/live/webtransport",
    handshakeTimeoutMs: 25,
    cooldownMs: 60_000,
    WebTransport: MockWT,
    WebSocket: MockWS,
    storage,
    onFallback: info => fallbacks.push(info)
  })

  const wsEndpoint = "wss://localhost:4001/live/websocket?_csrf_token=abc&vsn=2.0.0"
  const conn = new Transport(wsEndpoint, protocols)
  conn.binaryType = "arraybuffer"

  let openCalls = 0
  let errorCalls = 0
  const closeEvents = []
  const messages = []
  conn.onopen = () => { openCalls += 1 }
  conn.onerror = err => { errorCalls += 1; closeEvents.push({err}) }
  conn.onmessage = ev => { messages.push(ev.data) }
  conn.onclose = ev => { closeEvents.push(ev) }

  // Wait past handshakeTimeoutMs.
  await new Promise(resolve => setTimeout(resolve, 45))

  // Crucial invariant: no onerror/onclose emitted during WT -> WS silent handover!
  assert.equal(errorCalls, 0)
  assert.equal(closeEvents.length, 0)
  assert.equal(openCalls, 0)
  assert.equal(conn.mode, "websocket")
  assert.equal(fallbacks.length, 1)
  assert.equal(fallbacks[0].reason, "timeout")
  assert.ok(Number(storage.getItem("wt:cooldown_until")) > Date.now())

  const ws = MockWS.instances[0]
  assert.equal(ws.url, wsEndpoint)
  assert.deepEqual(ws.protocols, protocols)
  assert.equal(ws.binaryType, "arraybuffer")

  ws.triggerOpen()
  assert.equal(openCalls, 1)
  assert.equal(conn.readyState, 1)

  conn.send("hello-via-ws")
  assert.deepEqual(ws.sent, ["hello-via-ws"])

  ws.triggerMessage("reply-via-ws")
  assert.deepEqual(messages, ["reply-via-ws"])

  // Second connection skips WT immediately due to sessionStorage circuit breaker.
  const conn2 = new Transport(wsEndpoint, protocols)
  assert.equal(MockWT.instances.length, 1)
  assert.equal(MockWS.instances.length, 2)
  assert.equal(conn2.mode, "websocket")
  assert.equal(conn2.getStats().fallbackReason, "cooldown")

  // If fallback WebSocket itself fails, surface onerror/onclose so phoenix.js falls back to LongPoll.
  MockWS.instances[1].triggerError(new Error("ws blocked"))
  MockWS.instances[1].triggerClose({code: 1006, reason: "ws blocked", wasClean: false})
  assert.ok(conn2.readyState === 3)
})

test("pre-flight skips WebTransport when certHash is required without serverCertificateHashes support", () => {
  const MockWT = makeMockWebTransportClass()
  const MockWS = makeMockWebSocketClass()
  const fallbacks = []

  const Transport = WebTransportTransport.configure({
    wtUrl: "https://localhost:4433/live/webtransport",
    certHash: "0123456789abcdef".repeat(4),
    supportsServerCertificateHashes: false,
    WebTransport: MockWT,
    WebSocket: MockWS,
    storage: makeMemoryStorage(),
    onFallback: info => fallbacks.push(info)
  })

  const conn = new Transport("wss://localhost/live/websocket?vsn=2.0.0")
  assert.equal(MockWT.instances.length, 0)
  assert.equal(MockWS.instances.length, 1)
  assert.equal(conn.mode, "websocket")
  assert.equal(fallbacks[0].reason, "cert_hash_unsupported")
})

test("scopes stats per transport instance and invokes onStats hook", async () => {
  const MockWT = makeMockWebTransportClass(wt => {
    wt.readyDeferred.resolve()
  })
  const MockWS = makeMockWebSocketClass()
  const statsUpdatesA = []

  const TransportA = WebTransportTransport.configure({
    wtUrl: "https://localhost:4433/live/webtransport",
    WebTransport: MockWT,
    WebSocket: MockWS,
    storage: makeMemoryStorage(),
    onStats: s => statsUpdatesA.push(s)
  })
  const TransportB = WebTransportTransport.configure({
    wtUrl: "https://localhost:4433/socket/webtransport",
    WebTransport: MockWT,
    WebSocket: MockWS,
    storage: makeMemoryStorage()
  })

  const connA = new TransportA("wss://localhost/live/websocket")
  const connB = new TransportB("wss://localhost/socket/websocket")
  const receivedA = []
  const receivedB = []
  connA.onmessage = ev => receivedA.push(ev.data)
  connB.onmessage = ev => receivedB.push(ev.data)

  await flushMicrotasks()

  const lane1Bytes = encodeServerLane(1, [{type: 0, payload: "alpha"}])
  // Split across two chunks to test linear reassembly across chunk boundaries.
  const split = 6
  await connA.readLane(makeReadableFromChunks([lane1Bytes.subarray(0, split), lane1Bytes.subarray(split)]))

  const lane2Bytes = encodeServerLane(2, [{type: 1, payload: new Uint8Array([1, 2, 3, 4])}])
  await connB.readLane(makeReadableFromChunks([lane2Bytes]))

  assert.deepEqual(receivedA, ["alpha"])
  assert.equal(receivedB.length, 1)
  assert.deepEqual(Array.from(new Uint8Array(receivedB[0])), [1, 2, 3, 4])

  const statsA = connA.getStats()
  const statsB = connB.getStats()
  assert.equal(statsA.frames, 1)
  assert.equal(statsA.lanes[1].frames, 1)
  assert.equal(statsA.lanes[2], undefined)

  assert.equal(statsB.frames, 1)
  assert.equal(statsB.lanes[2].frames, 1)
  assert.equal(statsB.lanes[1], undefined)
  assert.ok(statsUpdatesA.length >= 2)
  assert.equal(compatStats.transport, "webtransport")
})

test("routes large binary pushes onto a dedicated client bidirectional upload stream", async () => {
  const MockWT = makeMockWebTransportClass(wt => {
    wt.readyDeferred.resolve()
  })
  const MockWS = makeMockWebSocketClass()

  const Transport = WebTransportTransport.configure({
    wtUrl: "https://localhost:4433/live/webtransport",
    uploadStreamThreshold: 128,
    WebTransport: MockWT,
    WebSocket: MockWS,
    storage: makeMemoryStorage()
  })

  const conn = new Transport("wss://localhost/live/websocket")
  await flushMicrotasks()

  const wt = MockWT.instances[0]
  assert.equal(wt.bidiStreams.length, 1)

  // Text and small binary stay on primary control stream (bidiStreams[0]).
  conn.send('["1","1","lv:phx-1","heartbeat",{}]')
  conn.send(new Uint8Array([10, 20, 30]).buffer)

  // Large binary chunks (>= 128 bytes) open a single secondary upload stream (bidiStreams[1]).
  const bigChunk1 = new Uint8Array(256).fill(7)
  const bigChunk2 = new Uint8Array(300).subarray(10) // view with non-zero byteOffset (290 bytes)
  bigChunk2.fill(9)
  conn.send(bigChunk1.buffer)
  conn.send(bigChunk2)

  // Another heartbeat stays on primary control stream.
  conn.send('["1","2","phoenix","heartbeat",{}]')

  await flushMicrotasks()

  assert.equal(wt.bidiStreams.length, 2)
  const controlWrites = wt.bidiStreams[0].writes.map(decodeFrame)
  const uploadWrites = wt.bidiStreams[1].writes.map(decodeFrame)

  assert.equal(controlWrites.length, 3)
  assert.equal(controlWrites[0].type, 0)
  assert.equal(controlWrites[1].type, 1)
  assert.deepEqual(Array.from(controlWrites[1].payload), [10, 20, 30])
  assert.equal(controlWrites[2].type, 0)

  assert.equal(uploadWrites.length, 2)
  assert.equal(uploadWrites[0].type, 1)
  assert.equal(uploadWrites[0].payload.length, 256)
  assert.equal(uploadWrites[0].payload[0], 7)
  assert.equal(uploadWrites[1].type, 1)
  assert.equal(uploadWrites[1].payload.length, 290)
  assert.equal(uploadWrites[1].payload[0], 9)

  const stats = conn.getStats()
  assert.equal(stats.sentFrames, 5)
  assert.equal(stats.uploadFrames, 2)
})

test("holds causal-barrier lane 0 frame until sibling lane arrives, with bounded safety timeout", async () => {
  const MockWT = makeMockWebTransportClass(wt => {
    wt.readyDeferred.resolve()
  })
  const MockWS = makeMockWebSocketClass()

  const Transport = WebTransportTransport.configure({
    wtUrl: "https://localhost:4433/live/webtransport",
    barrierTimeoutMs: 40,
    WebTransport: MockWT,
    WebSocket: MockWS,
    storage: makeMemoryStorage()
  })

  const conn = new Transport("wss://localhost/live/websocket")
  const received = []
  conn.onmessage = ev => received.push(ev.data)
  await flushMicrotasks()

  // Lane 0 arrives FIRST with barrier waiting for {"1": 1}, followed by another lane 0 frame.
  const barrierMsg = '["__wt_barrier",{"1":1},["1",null,"lv:phx-1","diff",{"e":[["flash",{}]]}]]'
  const normalLane0 = '["1",null,"lv:phx-1","diff",{"0":"later"}]'
  const lane0Stream = encodeServerLane(0, [
    {type: 0, payload: barrierMsg},
    {type: 0, payload: normalLane0}
  ])

  await conn.readLane(makeReadableFromChunks([lane0Stream]))
  // Held until lane 1 frame #1 arrives!
  assert.deepEqual(received, [])

  // Now lane 1 frame #1 arrives -> releases lane 1, then barriered flash, then normalLane0 in FIFO order!
  const compMsg = '["1",null,"lv:phx-1","diff",{"c":{"1":{"0":"delta"}}}]'
  const lane1Stream = encodeServerLane(1, [{type: 0, payload: compMsg}])
  await conn.readLane(makeReadableFromChunks([lane1Stream]))

  assert.deepEqual(received, [
    compMsg,
    '["1",null,"lv:phx-1","diff",{"e":[["flash",{}]]}]',
    normalLane0
  ])

  // Test safety timeout if sibling lane 2 never arrives
  const timedBarrier = '["__wt_barrier",{"2":1},["1",null,"lv:phx-1","diff",{"e":[["timed",{}]]}]]'
  const lane0More = encodeServerLane(0, [{type: 0, payload: timedBarrier}])
  // Feed without lane header by dispatching directly on existing lane 0 stream simulation
  conn._dispatchTextFrame(0, timedBarrier)
  assert.equal(received.length, 3)

  await new Promise(resolve => setTimeout(resolve, 60))
  assert.equal(received.length, 4)
  assert.equal(received[3], '["1",null,"lv:phx-1","diff",{"e":[["timed",{}]]}]')
  assert.equal(conn.getStats().causalBarriers, 2)
  assert.equal(conn.getStats().causalTimeouts, 1)
  void lane0More
})

test("sends and receives RFC 9297 datagrams and falls back to control stream when oversized", async () => {
  const sentDatagrams = []
  const inboundDgram = makeDeferred()
  const MockWT = makeMockWebTransportClass(wt => {
    wt.datagrams = {
      maxDatagramSize: 32,
      writable: {
        getWriter(){
          return {
            async write(chunk){ sentDatagrams.push(chunk) }
          }
        }
      },
      readable: {
        getReader(){
          let count = 0
          return {
            async read(){
              if(count === 0){
                count += 1
                return {value: await inboundDgram.promise, done: false}
              }
              return {done: true}
            }
          }
        }
      }
    }
    wt.readyDeferred.resolve()
  })
  const MockWS = makeMockWebSocketClass()

  const Transport = WebTransportTransport.configure({
    wtUrl: "https://localhost:4433/live/webtransport",
    WebTransport: MockWT,
    WebSocket: MockWS,
    storage: makeMemoryStorage()
  })

  const conn = new Transport("wss://localhost/live/websocket")
  const received = []
  conn.onmessage = ev => received.push(ev.data)
  await flushMicrotasks()

  // Fits maxDatagramSize -> sent via datagram writer
  conn.sendDatagram("cursor:1,2")
  // Exceeds maxDatagramSize -> automatically falls back to control stream
  conn.sendDatagram("x".repeat(64))

  // Inbound datagram delivered to onmessage
  inboundDgram.resolve(new Uint8Array([0, ...new TextEncoder().encode("pong_dgram")]))
  await flushMicrotasks()

  assert.equal(sentDatagrams.length, 1)
  assert.equal(sentDatagrams[0][0], 0)
  assert.equal(new TextDecoder().decode(sentDatagrams[0].subarray(1)), "cursor:1,2")

  const wt = MockWT.instances[0]
  assert.equal(wt.bidiStreams[0].writes.length, 1)
  assert.equal(decodeFrame(wt.bidiStreams[0].writes[0]).payload.length, 64)
  assert.deepEqual(received, ["pong_dgram"])

  const stats = conn.getStats()
  assert.equal(stats.datagramsSent, 1)
  assert.equal(stats.datagramFallbacks, 1)
  assert.equal(stats.datagramsReceived, 1)
})

test("unblocks causal barrier immediately when sibling lane stream resets or closes", async () => {
  const MockWT = makeMockWebTransportClass(wt => {
    wt.readyDeferred.resolve()
  })
  const MockWS = makeMockWebSocketClass()

  const Transport = WebTransportTransport.configure({
    wtUrl: "https://localhost:4433/live/webtransport",
    barrierTimeoutMs: 5000,
    WebTransport: MockWT,
    WebSocket: MockWS,
    storage: makeMemoryStorage()
  })

  const conn = new Transport("wss://localhost/live/websocket")
  const received = []
  conn.onmessage = ev => received.push(ev.data)
  await flushMicrotasks()

  const barrierMsg = '["__wt_barrier",{"3":1},["1",null,"lv:phx-1","diff",{"e":[["unblocked",{}]]}]]'
  conn._dispatchTextFrame(0, barrierMsg)
  assert.equal(received.length, 0)

  // Lane 3 opens (writes 4-byte lane header 3) and then closes/resets before sending frame #1.
  const lane3Header = new Uint8Array(4)
  new DataView(lane3Header.buffer).setUint32(0, 3)
  await conn.readLane(makeReadableFromChunks([lane3Header]))

  assert.deepEqual(received, ['["1",null,"lv:phx-1","diff",{"e":[["unblocked",{}]]}]'])
  assert.equal(conn.getStats().causalTimeouts, 0)
})

test("sendDatagram routes via WebSocket when in fallback mode", () => {
  const MockWS = makeMockWebSocketClass()
  const Transport = WebTransportTransport.configure({
    wtUrl: "https://localhost:4433/live/webtransport",
    WebTransport: undefined,
    WebSocket: MockWS,
    storage: makeMemoryStorage()
  })

  const conn = new Transport("wss://localhost/live/websocket")
  assert.equal(conn.mode, "websocket")
  MockWS.instances[0].triggerOpen()

  conn.sendDatagram("ephemeral-ping")
  assert.deepEqual(MockWS.instances[0].sent, ["ephemeral-ping"])
  assert.equal(conn.getStats().datagramFallbacks, 1)
})

test("reassembles frames across 1-byte chunks, empty payloads, and non-canonical barrier JSON", async () => {
  const MockWT = makeMockWebTransportClass(wt => {
    wt.readyDeferred.resolve()
  })
  const MockWS = makeMockWebSocketClass()

  const Transport = WebTransportTransport.configure({
    wtUrl: "https://localhost:4433/live/webtransport",
    WebTransport: MockWT,
    WebSocket: MockWS,
    storage: makeMemoryStorage()
  })

  const conn = new Transport("wss://localhost/live/websocket")
  const received = []
  conn.onmessage = ev => received.push(ev.data)
  await flushMicrotasks()

  const laneBytes = encodeServerLane(1, [
    {type: 0, payload: ""},
    {type: 0, payload: "chunked-text"},
    {type: 1, payload: new Uint8Array([9, 8, 7])}
  ])

  const oneByteChunks = []
  for(let i = 0; i < laneBytes.length; i++){
    oneByteChunks.push(laneBytes.subarray(i, i + 1))
  }
  await conn.readLane(makeReadableFromChunks(oneByteChunks))

  assert.equal(received.length, 3)
  assert.equal(received[0], "")
  assert.equal(received[1], "chunked-text")
  assert.deepEqual(Array.from(new Uint8Array(received[2])), [9, 8, 7])

  // Non-canonical whitespace in barrier JSON falls back cleanly to JSON.parse.
  const spacedBarrier = '["__wt_barrier", {"1": 1}, ["1", null, "lv:phx-1", "diff", {"e": [["ok", {}]]}]]'
  conn._dispatchTextFrame(0, spacedBarrier)
  assert.equal(received.length, 4)
  assert.equal(received[3], '["1",null,"lv:phx-1","diff",{"e":[["ok",{}]]}]')
})

test("opt-in statsThrottleMs coalesces per-frame onStats snapshots", async () => {
  const MockWT = makeMockWebTransportClass(wt => {
    wt.readyDeferred.resolve()
  })
  const MockWS = makeMockWebSocketClass()
  const snapshots = []

  const Transport = WebTransportTransport.configure({
    wtUrl: "https://localhost:4433/live/webtransport",
    statsThrottleMs: 25,
    WebTransport: MockWT,
    WebSocket: MockWS,
    storage: makeMemoryStorage(),
    onStats: s => snapshots.push(s)
  })

  const conn = new Transport("wss://localhost/live/websocket")
  await flushMicrotasks()
  // open() emits immediately once
  assert.equal(snapshots.length, 1)

  const frames = []
  for(let i = 0; i < 20; i++){
    frames.push({type: 0, payload: `msg-${i}`})
  }
  await conn.readLane(makeReadableFromChunks([encodeServerLane(1, frames)]))
  // Still coalesced until statsThrottleMs fires
  assert.equal(snapshots.length, 1)

  await new Promise(resolve => setTimeout(resolve, 40))
  assert.equal(snapshots.length, 2)
  assert.equal(snapshots[1].frames, 20)
  conn.close(1000, "done")
})

test("tracks bufferedAmount across pending control and upload writes and in WS fallback", async () => {
  const controlGate = makeDeferred()
  const uploadGate = makeDeferred()

  const MockWT = makeMockWebTransportClass(wt => {
    wt.createBidirectionalStream = async () => {
      const idx = wt.bidiStreams.length
      const gate = idx === 0 ? controlGate : uploadGate
      const writes = []
      const stream = {
        writes,
        writable: {
          getWriter(){
            return {
              async write(chunk){
                writes.push(chunk)
                await gate.promise
              }
            }
          },
          async close(){}
        }
      }
      wt.bidiStreams.push(stream)
      return stream
    }
    wt.readyDeferred.resolve()
  })
  const MockWS = makeMockWebSocketClass()

  const Transport = WebTransportTransport.configure({
    wtUrl: "https://localhost:4433/live/webtransport",
    uploadStreamThreshold: 8,
    WebTransport: MockWT,
    WebSocket: MockWS,
    storage: makeMemoryStorage()
  })

  const conn = new Transport("wss://localhost/live/websocket")
  await flushMicrotasks()
  assert.equal(conn.bufferedAmount, 0)

  // Small text frame -> 5-byte header + 5-byte payload = 10 bytes
  conn.send("hello")
  assert.equal(conn.bufferedAmount, 10)

  // Large binary frame -> 5-byte header + 16-byte payload = 21 bytes on upload stream
  conn.send(new Uint8Array(16))
  assert.equal(conn.bufferedAmount, 31)

  controlGate.resolve()
  await flushMicrotasks()
  assert.equal(conn.bufferedAmount, 21)

  uploadGate.resolve()
  await flushMicrotasks()
  assert.equal(conn.bufferedAmount, 0)
  conn.close(1000, "done")

  // WebSocket fallback delegates bufferedAmount directly to the underlying WS instance.
  const FallbackTransport = WebTransportTransport.configure({
    wtUrl: "https://localhost:4433/live/webtransport",
    WebTransport: undefined,
    WebSocket: MockWS,
    storage: makeMemoryStorage()
  })
  const wsConn = new FallbackTransport("wss://localhost/live/websocket")
  const ws = MockWS.instances[MockWS.instances.length - 1]
  ws.bufferedAmount = 4096
  assert.equal(wsConn.bufferedAmount, 4096)
  wsConn.close(1000, "done")
})

test("resetCooldownOnNetworkChange clears cooldown on online/connection change and detaches on close", async () => {
  const listeners = new Map()
  const origAdd = globalThis.addEventListener
  const origRemove = globalThis.removeEventListener
  globalThis.addEventListener = (type, fn) => {
    const set = listeners.get(type) || new Set()
    set.add(fn)
    listeners.set(type, set)
  }
  globalThis.removeEventListener = (type, fn) => {
    const set = listeners.get(type)
    if(set){ set.delete(fn) }
  }

  try {
    const storage = makeMemoryStorage()
    const key = "wt:net_test_cooldown"
    storage.setItem(key, String(Date.now() + 60_000))

    const MockWS = makeMockWebSocketClass()
    const Transport = WebTransportTransport.configure({
      wtUrl: "https://localhost:4433/live/webtransport",
      cooldownKey: key,
      WebTransport: undefined,
      WebSocket: MockWS,
      storage
    })

    const conn = new Transport("wss://localhost/live/websocket")
    assert.equal(listeners.get("online").size, 1)
    assert.ok(storage.getItem(key) !== null)

    // Simulate network recovery ("online" event) -> cooldown cleared immediately.
    for(const fn of listeners.get("online")){ fn() }
    assert.equal(storage.getItem(key), null)

    // Closing must detach listener so repeated reconnects never leak.
    MockWS.instances[0].triggerOpen()
    MockWS.instances[0].triggerClose({code: 1000, reason: "", wasClean: true})
    assert.equal(listeners.get("online").size, 0)

    // Opt-out via resetCooldownOnNetworkChange: false attaches no listeners.
    const NoResetTransport = WebTransportTransport.configure({
      wtUrl: "https://localhost:4433/live/webtransport",
      cooldownKey: key,
      resetCooldownOnNetworkChange: false,
      WebTransport: undefined,
      WebSocket: MockWS,
      storage
    })
    const conn2 = new NoResetTransport("wss://localhost/live/websocket")
    assert.equal(listeners.get("online").size, 0)
    conn2.close(1000, "done")
  } finally {
    globalThis.addEventListener = origAdd
    globalThis.removeEventListener = origRemove
  }
})
