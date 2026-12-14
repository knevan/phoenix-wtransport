// A phoenix.js transport that speaks WebTransport with automatic 3-tier
// fallback (WebTransport -> WebSocket -> LongPoll).
//
// phoenix.js only needs a WebSocket-shaped object: readyState, send(), close(),
// binaryType, skipHeartbeat, and the four on* callbacks. This class satisfies
// that contract, so it plugs into:
//
//   new LiveSocket("/live", Socket, {
//     transport: WebTransportTransport.configure({
//       wtUrl: "https://localhost:4433/live/webtransport",
//       certHash: "...",
//       handshakeTimeoutMs: 1800
//     }),
//     longPollFallbackMs: 3000
//   })
//
// without patching phoenix.js or Phoenix LiveView.
//
// Wire format (see lib/phoenix_wtransport/frame.ex):
//   client -> server: primary bidi control stream + optional dedicated upload
//                     bidi stream for large binary pushes, sending frames
//                     <<len:32, type:8, payload>> where type is 0 (text),
//                     1 (binary), or 2 (pre-join auth token).
//   server -> client: one unidirectional stream per lane, starting with
//                     <<lane:32>> then frames.

const CONNECTING = 0
const OPEN = 1
const CLOSING = 2
const CLOSED = 3

const FRAME_TEXT = 0
const FRAME_BINARY = 1
const FRAME_AUTH = 2

const AUTH_TOKEN_PREFIX = "base64url.bearer.phx."
const DEFAULT_HANDSHAKE_TIMEOUT_MS = 1800
const DEFAULT_COOLDOWN_MS = 5 * 60 * 1000
const DEFAULT_COOLDOWN_KEY = "wt:cooldown_until"
const DEFAULT_UPLOAD_STREAM_THRESHOLD = 4096
const DEFAULT_BARRIER_TIMEOUT_MS = 250
const DEFAULT_MAX_BARRIER_QUEUE = 64
const BARRIER_PREFIX = '["__wt_barrier",'

const encoder = new TextEncoder()
const decoder = new TextDecoder()

function createStats(transport = "webtransport"){
  return {
    transport,
    mode: transport,
    fallbackReason: null,
    frames: 0,
    bytes: 0,
    sentFrames: 0,
    sentBytes: 0,
    uploadFrames: 0,
    uploadBytes: 0,
    datagramsSent: 0,
    datagramsReceived: 0,
    datagramFallbacks: 0,
    causalBarriers: 0,
    causalTimeouts: 0,
    lanes: {},
    reset(mode = this.transport){
      this.transport = mode
      this.mode = mode
      this.frames = 0
      this.bytes = 0
      this.sentFrames = 0
      this.sentBytes = 0
      this.uploadFrames = 0
      this.uploadBytes = 0
      this.datagramsSent = 0
      this.datagramsReceived = 0
      this.datagramFallbacks = 0
      this.causalBarriers = 0
      this.causalTimeouts = 0
      this.lanes = {}
    }
  }
}

function cloneStats(src){
  const lanes = {}
  for(const [lane, entry] of Object.entries(src.lanes)){
    lanes[lane] = {frames: entry.frames, bytes: entry.bytes}
  }
  return {
    transport: src.transport,
    mode: src.mode,
    fallbackReason: src.fallbackReason,
    frames: src.frames,
    bytes: src.bytes,
    sentFrames: src.sentFrames,
    sentBytes: src.sentBytes,
    uploadFrames: src.uploadFrames,
    uploadBytes: src.uploadBytes,
    datagramsSent: src.datagramsSent,
    datagramsReceived: src.datagramsReceived,
    datagramFallbacks: src.datagramFallbacks,
    causalBarriers: src.causalBarriers,
    causalTimeouts: src.causalTimeouts,
    lanes
  }
}

// Backwards-compatible view of the most recently created instance's stats.
// Prefer `transport.getStats()` / `configure({ onStats })` when mounting
// multiple Socket/LiveSocket instances on the same page.
let latestInstanceStats = createStats("webtransport")

export const stats = {
  get transport(){ return latestInstanceStats.transport },
  get mode(){ return latestInstanceStats.mode },
  get fallbackReason(){ return latestInstanceStats.fallbackReason },
  get frames(){ return latestInstanceStats.frames },
  get bytes(){ return latestInstanceStats.bytes },
  get sentFrames(){ return latestInstanceStats.sentFrames },
  get sentBytes(){ return latestInstanceStats.sentBytes },
  get uploadFrames(){ return latestInstanceStats.uploadFrames },
  get uploadBytes(){ return latestInstanceStats.uploadBytes },
  get datagramsSent(){ return latestInstanceStats.datagramsSent },
  get datagramsReceived(){ return latestInstanceStats.datagramsReceived },
  get datagramFallbacks(){ return latestInstanceStats.datagramFallbacks },
  get causalBarriers(){ return latestInstanceStats.causalBarriers },
  get causalTimeouts(){ return latestInstanceStats.causalTimeouts },
  get lanes(){ return latestInstanceStats.lanes },
  reset(){ latestInstanceStats.reset() }
}

export default class WebTransportTransport {
  // Set once from the page's <meta name="wt-cert-hash"> before connecting,
  // or pass `certHash` to `WebTransportTransport.configure({ certHash })`.
  static certHash = null

  static configure(config = {}){
    const baseConfig = {...config}
    class ConfiguredWebTransportTransport extends WebTransportTransport {
      constructor(endPoint, protocols){
        super(endPoint, protocols, baseConfig)
      }
    }
    return ConfiguredWebTransportTransport
  }

  constructor(endPoint, protocols, config = {}){
    this.readyState = CONNECTING
    this.onopen = () => {}
    this.onerror = () => {}
    this.onmessage = () => {}
    this.onclose = () => {}
    this.skipHeartbeat = false

    this._bufferedAmount = 0
    this._binaryType = "arraybuffer"
    this._config = config
    this._protocols = protocols
    this._authProtocol = extractAuthProtocol(protocols)
    this._certHash = config.certHash !== undefined
      ? config.certHash
      : (this.constructor.certHash ?? WebTransportTransport.certHash)

    this._handshakeTimeoutMs = numberOr(config.handshakeTimeoutMs, DEFAULT_HANDSHAKE_TIMEOUT_MS)
    this._cooldownMs = numberOr(config.cooldownMs, DEFAULT_COOLDOWN_MS)
    this._cooldownKey = config.cooldownKey || DEFAULT_COOLDOWN_KEY
    this._resetCooldownOnNetworkChange = config.resetCooldownOnNetworkChange !== false
    this._uploadStreamThreshold = numberOr(config.uploadStreamThreshold, DEFAULT_UPLOAD_STREAM_THRESHOLD)
    this._barrierTimeoutMs = numberOr(config.barrierTimeoutMs, DEFAULT_BARRIER_TIMEOUT_MS)
    this._maxBarrierQueue = numberOr(config.maxBarrierQueue, DEFAULT_MAX_BARRIER_QUEUE)
    this._statsThrottleMs = Math.max(0, numberOr(config.statsThrottleMs, 0))
    this._storage = config.storage !== undefined ? config.storage : safeSessionStorage()

    const urls = deriveUrls(endPoint, config, Boolean(this._authProtocol))
    this.wsUrl = urls.wsUrl
    this.wtUrl = urls.wtUrl
    this.url = this.wtUrl

    this._stats = createStats("webtransport")
    latestInstanceStats = this._stats

    this._mode = "webtransport"
    this._opened = false
    this._closedByClient = false
    this._attemptId = 0
    this._handshakeTimer = null
    this._statsTimer = null
    this._statsDirty = false
    this._networkListener = null
    this._networkConnection = null
    this._ws = null
    this.transport = null
    this.control = null
    this.writer = null
    this._datagramWriter = null
    this._uploadStream = null
    this._uploadWriter = null
    this._uploadStreamPromise = null
    this._uploadWriteQueue = Promise.resolve()
    this._laneRecvSeq = {}
    this._closedLanes = new Set()
    this._barrierQueue = []

    this._attachNetworkListeners()
    this.connect()
  }

  get bufferedAmount(){
    if(this._mode === "websocket" && this._ws){
      return typeof this._ws.bufferedAmount === "number" ? this._ws.bufferedAmount : 0
    }
    return this._bufferedAmount
  }

  get binaryType(){
    return this._binaryType
  }

  set binaryType(value){
    this._binaryType = value
    if(this._ws){
      this._ws.binaryType = value
    }
  }

  get mode(){
    return this._mode
  }

  getStats(){
    return cloneStats(this._stats)
  }

  connect(){
    const preflightReason = this._preflightFailureReason()
    if(preflightReason){
      this._fallbackToWebSocket(preflightReason, null, {recordCooldown: false})
      return
    }

    const attemptId = ++this._attemptId
    const WebTransportCtor = this._getWebTransportCtor()
    const options = {}
    if(this._certHash){
      options.serverCertificateHashes = [{
        algorithm: "sha-256",
        value: hexToBytes(this._certHash)
      }]
    }

    if(this._handshakeTimeoutMs > 0){
      this._handshakeTimer = setTimeout(() => {
        if(this._isAttemptActive(attemptId) && !this._opened){
          this._fallbackToWebSocket("timeout", new Error(`WebTransport handshake timed out after ${this._handshakeTimeoutMs}ms`))
        }
      }, this._handshakeTimeoutMs)
    }

    try {
      this.transport = new WebTransportCtor(this.wtUrl, options)
    } catch(error){
      this._fallbackToWebSocket("error", error)
      return
    }

    this.transport.closed
      .then(info => this._onWTClosed(attemptId, info))
      .catch(error => this._onWTFailed(attemptId, error))

    this.transport.ready
      .then(() => this.open(attemptId))
      .catch(error => this._onWTFailed(attemptId, error))
  }

  async open(attemptId = this._attemptId){
    if(!this._isAttemptActive(attemptId)){ return }

    let control
    try {
      control = await this.transport.createBidirectionalStream()
    } catch(error){
      if(this._isAttemptActive(attemptId) && !this._opened){
        this._fallbackToWebSocket("error", error)
      }
      return
    }

    if(!this._isAttemptActive(attemptId)){
      closeWritableQuietly(control && control.writable)
      return
    }

    const writer = control.writable.getWriter()

    if(this._authProtocol){
      try {
        const authFrame = encodeFrame(FRAME_AUTH, encoder.encode(this._authProtocol))
        await writer.write(authFrame)
      } catch(error){
        if(this._isAttemptActive(attemptId) && !this._opened){
          this._fallbackToWebSocket("error", error)
        }
        return
      }

      if(!this._isAttemptActive(attemptId)){
        closeWritableQuietly(control && control.writable)
        return
      }
    }

    this._clearHandshakeTimer()
    this.control = control
    this.writer = writer
    this._datagramWriter =
      this.transport && this.transport.datagrams && this.transport.datagrams.writable
        ? this.transport.datagrams.writable.getWriter()
        : null
    this._opened = true
    this.readyState = OPEN
    this._clearCooldown()
    this._stats.reset("webtransport")
    this._emitStats({immediate: true})
    this.onopen()
    this.readLanes(attemptId)
    this.readDatagrams(attemptId)
  }

  async readLanes(attemptId = this._attemptId){
    if(!this.transport || !this.transport.incomingUnidirectionalStreams){ return }
    const reader = this.transport.incomingUnidirectionalStreams.getReader()
    try {
      while(this._isAttemptActive(attemptId)){
        const {value: stream, done} = await reader.read()
        if(done || !this._isAttemptActive(attemptId)){ break }
        this.readLane(stream, attemptId)
      }
    } catch(_error){
      // The session is closing; transport.closed reports the reason.
    }
  }

  // Frames can be tens of megabytes. Chunks are kept in a cursor-indexed queue
  // and joined once per frame, so reading stays strictly linear and the page
  // keeps draining, letting the browser extend the stream's flow-control window.
  async readLane(stream, attemptId = this._attemptId){
    const reader = stream.getReader()
    const queue = new ChunkQueue()
    let lane = null
    let need = null      // bytes of the frame being assembled (4 + len)
    try {
      while(this._isAttemptActive(attemptId)){
        const {value, done} = await reader.read()
        if(done || !this._isAttemptActive(attemptId)){ break }
        queue.push(value)
        while(true){
          if(lane === null){
            if(queue.length < 4){ break }
            lane = readUint32(queue.take(4), 0)
            this._closedLanes.delete(lane)
            this._laneRecvSeq[lane] = 0
            this._stats.lanes[lane] = this._stats.lanes[lane] || {frames: 0, bytes: 0}
            continue
          }
          if(need === null){
            if(queue.length < 4){ break }
            const len = queue.peekUint32()
            if(len < 1){
              this.fail(new Error("invalid frame length"))
              return
            }
            need = len + 4
          }
          if(queue.length < need){ break }
          const len = need - 4
          need = null
          const header = queue.take(5)
          const type = header[4]
          const payload = queue.take(len - 1)
          this._laneRecvSeq[lane] = (this._laneRecvSeq[lane] || 0) + 1
          this._stats.frames += 1
          this._stats.bytes += len
          this._stats.lanes[lane].frames += 1
          this._stats.lanes[lane].bytes += len
          this._emitStats()
          if(type === FRAME_TEXT){
            this._dispatchTextFrame(lane, decoder.decode(payload))
          } else if(type === FRAME_BINARY){
            const buffer = (payload.byteOffset === 0 && payload.byteLength === payload.buffer.byteLength)
              ? payload.buffer
              : payload.slice().buffer
            this.onmessage({data: buffer})
            if(lane !== 0){ this._flushBarriers() }
          }
        }
      }
    } catch(_error){
      // Stream reset or session closed.
    } finally {
      if(lane !== null && lane !== 0){
        this._closedLanes.add(lane)
        this._flushBarriers()
      }
    }
  }

  async readDatagrams(attemptId = this._attemptId){
    if(!this.transport || !this.transport.datagrams || !this.transport.datagrams.readable){ return }
    const reader = this.transport.datagrams.readable.getReader()
    try {
      while(this._isAttemptActive(attemptId)){
        const {value, done} = await reader.read()
        if(done || !this._isAttemptActive(attemptId)){ break }
        if(!value || value.length < 1){ continue }
        const type = value[0]
        const payload = value.subarray(1)
        this._stats.datagramsReceived += 1
        this._stats.frames += 1
        this._stats.bytes += value.length
        this._emitStats()
        if(type === FRAME_TEXT){
          this.onmessage({data: decoder.decode(payload)})
        } else if(type === FRAME_BINARY){
          this.onmessage({data: payload.slice().buffer})
        }
      }
    } catch(_error){
      // Session closed or datagrams unavailable.
    }
  }

  sendDatagram(data){
    if(this.readyState !== OPEN){ return }

    if(this._mode === "websocket" || !this._datagramWriter){
      this._stats.datagramFallbacks += 1
      this._emitStats()
      this.send(data)
      return
    }

    const isText = typeof data === "string"
    const payload = isText ? encoder.encode(data) : toUint8Array(data)
    const wire = new Uint8Array(1 + payload.length)
    wire[0] = isText ? FRAME_TEXT : FRAME_BINARY
    wire.set(payload, 1)

    const maxSize = this.transport && this.transport.datagrams && this.transport.datagrams.maxDatagramSize
    if(typeof maxSize === "number" && maxSize > 0 && wire.length > maxSize){
      this._stats.datagramFallbacks += 1
      this._emitStats()
      this.send(data)
      return
    }

    this._stats.datagramsSent += 1
    this._emitStats()
    const attemptId = this._attemptId
    this._datagramWriter.write(wire).catch(() => {
      if(this._isAttemptActive(attemptId) && this.readyState === OPEN){
        this._stats.datagramFallbacks += 1
        this._emitStats()
        this.send(data)
      }
    })
  }

  send(data){
    if(this.readyState !== OPEN){ return }

    if(this._mode === "websocket"){
      this._ws.send(data)
      return
    }

    const isText = typeof data === "string"
    const payload = isText ? encoder.encode(data) : toUint8Array(data)
    const type = isText ? FRAME_TEXT : FRAME_BINARY
    const frame = encodeFrame(type, payload)

    this._stats.sentFrames += 1
    this._stats.sentBytes += frame.length

    if(!isText && payload.length >= this._uploadStreamThreshold){
      this._stats.uploadFrames += 1
      this._stats.uploadBytes += frame.length
      this._emitStats()
      this._writeUpload(frame)
      return
    }

    this._emitStats()
    const attemptId = this._attemptId
    const frameLen = frame.length
    this._bufferedAmount += frameLen
    this.writer.write(frame)
      .catch(error => {
        if(this._isAttemptActive(attemptId) && this.readyState === OPEN){
          this.fail(error)
        }
      })
      .finally(() => {
        this._bufferedAmount = Math.max(0, this._bufferedAmount - frameLen)
      })
  }

  close(code, reason){
    if(this.readyState === CLOSED || this.readyState === CLOSING){ return }
    this._closedByClient = true
    this._clearHandshakeTimer()
    this.readyState = CLOSING

    if(this._mode === "websocket" && this._ws){
      try {
        if(code !== undefined){
          this._ws.close(code, reason || "")
        } else {
          this._ws.close()
        }
      } catch(_e){
        this._clearStatsTimer()
        this._detachNetworkListeners()
        this.readyState = CLOSED
      }
      return
    }

    this._attemptId++
    if(this.transport){
      try {
        this.transport.close({closeCode: code ?? 0, reason: reason || ""})
      } catch(_e){
        this.finish({closeCode: code ?? 1000, reason: reason || ""})
      }
    } else {
      this.finish({closeCode: code ?? 1000, reason: reason || ""})
    }
  }

  finish(info){
    if(this.readyState === CLOSED){ return }
    this._clearHandshakeTimer()
    this._clearStatsTimer()
    this._clearBarriers()
    this._detachNetworkListeners()
    this._bufferedAmount = 0
    this.readyState = CLOSED
    const closeCode = info && info.closeCode !== undefined ? info.closeCode : 1000
    const reason = (info && info.reason) || ""
    this.onclose({code: closeCode, reason, wasClean: true})
  }

  fail(error){
    if(this.readyState === CLOSED){ return }
    this._clearHandshakeTimer()
    this._clearStatsTimer()
    this._clearBarriers()
    this._detachNetworkListeners()
    this._bufferedAmount = 0
    this.readyState = CLOSED
    console.warn("[phoenix_wtransport] session failed:", error && (error.message || error), this.url)
    this.onerror(error)
    this.onclose({code: 1006, reason: String(error), wasClean: false})
  }

  // -- Internal fallback & upload stream helpers -----------------------------

  _getWebTransportCtor(){
    return this._config.WebTransport || globalThis.WebTransport
  }

  _getWebSocketCtor(){
    return this._config.WebSocket || globalThis.WebSocket
  }

  _isAttemptActive(attemptId){
    return (
      attemptId === this._attemptId &&
      !this._closedByClient &&
      this._mode === "webtransport" &&
      this.readyState !== CLOSING &&
      this.readyState !== CLOSED
    )
  }

  _preflightFailureReason(){
    if(typeof this._getWebTransportCtor() !== "function"){
      return "unsupported"
    }
    if(this._certHash && !this._supportsServerCertificateHashes()){
      return "cert_hash_unsupported"
    }
    if(this._isCooldownActive()){
      return "cooldown"
    }
    return null
  }

  _supportsServerCertificateHashes(){
    const override = this._config.supportsServerCertificateHashes
    if(typeof override === "function"){ return Boolean(override()) }
    if(typeof override === "boolean"){ return override }

    if(typeof navigator === "undefined"){ return true }
    if(navigator.userAgentData && Array.isArray(navigator.userAgentData.brands)){
      const hasChromium = navigator.userAgentData.brands.some(b =>
        /Chromium|Google Chrome|Microsoft Edge|Opera/i.test(b.brand)
      )
      if(hasChromium){ return true }
      if(navigator.userAgentData.brands.length > 0){ return false }
    }

    const ua = navigator.userAgent || ""
    if(!ua){ return true }
    if(/Firefox\//i.test(ua)){ return false }
    return /Chrome\/|Chromium\/|Edg\//i.test(ua)
  }

  _isCooldownActive(){
    if(!this._storage || this._cooldownMs <= 0){ return false }
    try {
      const raw = this._storage.getItem(this._cooldownKey)
      if(!raw){ return false }
      const until = Number(raw)
      if(Number.isFinite(until) && until > Date.now()){
        return true
      }
      this._storage.removeItem(this._cooldownKey)
      return false
    } catch(_e){
      return false
    }
  }

  _recordCooldown(){
    if(!this._storage || this._cooldownMs <= 0){ return }
    try {
      this._storage.setItem(this._cooldownKey, String(Date.now() + this._cooldownMs))
    } catch(_e){
      // Ignore storage quota or SecurityError in restricted frames.
    }
  }

  _clearCooldown(){
    if(!this._storage){ return }
    try {
      this._storage.removeItem(this._cooldownKey)
    } catch(_e){
      // Ignore storage errors.
    }
  }

  _attachNetworkListeners(){
    if(!this._resetCooldownOnNetworkChange || this._networkListener){ return }
    const onNetworkChange = () => this._clearCooldown()
    this._networkListener = onNetworkChange

    if(typeof globalThis.addEventListener === "function"){
      try { globalThis.addEventListener("online", onNetworkChange) } catch(_e){}
    }

    const conn = typeof navigator !== "undefined" ? navigator.connection : null
    if(conn && typeof conn.addEventListener === "function"){
      this._networkConnection = conn
      try { conn.addEventListener("change", onNetworkChange) } catch(_e){}
    }
  }

  _detachNetworkListeners(){
    const onNetworkChange = this._networkListener
    if(!onNetworkChange){ return }
    this._networkListener = null

    if(typeof globalThis.removeEventListener === "function"){
      try { globalThis.removeEventListener("online", onNetworkChange) } catch(_e){}
    }

    const conn = this._networkConnection
    this._networkConnection = null
    if(conn && typeof conn.removeEventListener === "function"){
      try { conn.removeEventListener("change", onNetworkChange) } catch(_e){}
    }
  }

  _clearHandshakeTimer(){
    if(this._handshakeTimer !== null){
      clearTimeout(this._handshakeTimer)
      this._handshakeTimer = null
    }
  }

  _onWTClosed(attemptId, info){
    if(this._closedByClient){
      this.finish(info || {closeCode: 1000, reason: ""})
      return
    }
    if(attemptId !== this._attemptId || this._mode !== "webtransport"){ return }

    if(!this._opened){
      this._fallbackToWebSocket("closed_before_open", info)
      return
    }

    this.finish(info)
  }

  _onWTFailed(attemptId, error){
    if(this._closedByClient){
      this.finish({closeCode: 1000, reason: ""})
      return
    }
    if(attemptId !== this._attemptId || this._mode !== "webtransport"){ return }

    if(!this._opened){
      this._fallbackToWebSocket("error", error)
      return
    }

    this.fail(error)
  }

  _fallbackToWebSocket(reason, error, {recordCooldown = true} = {}){
    if(this._closedByClient || this._opened || this._mode === "websocket"){ return }
    if(this.readyState === CLOSING || this.readyState === CLOSED){ return }

    this._clearHandshakeTimer()
    this._attemptId++

    if(this.transport){
      const wt = this.transport
      this.transport = null
      try { wt.close({closeCode: 1000, reason: "fallback"}) } catch(_e){}
    }

    if(recordCooldown){
      this._recordCooldown()
    }

    this._mode = "websocket"
    this._bufferedAmount = 0
    this._stats.transport = "websocket"
    this._stats.mode = "websocket"
    this._stats.fallbackReason = reason
    this.url = this.wsUrl
    this._emitStats({immediate: true})

    if(typeof this._config.onFallback === "function"){
      try {
        this._config.onFallback({
          reason,
          mode: "websocket",
          wtUrl: this.wtUrl,
          wsUrl: this.wsUrl,
          error
        })
      } catch(_e){
        // User diagnostic hook errors must not break connection fallback.
      }
    }

    const WebSocketCtor = this._getWebSocketCtor()
    if(typeof WebSocketCtor !== "function"){
      queueMicrotask(() => this.fail(error || new Error("WebSocket fallback unavailable")))
      return
    }

    let ws
    try {
      ws = this._protocols !== undefined
        ? new WebSocketCtor(this.wsUrl, this._protocols)
        : new WebSocketCtor(this.wsUrl)
    } catch(wsError){
      queueMicrotask(() => this.fail(wsError))
      return
    }

    ws.binaryType = this._binaryType
    this._ws = ws

    ws.onopen = () => {
      if(this._closedByClient || this.readyState === CLOSING || this.readyState === CLOSED){
        try { ws.close() } catch(_e){}
        return
      }
      this._opened = true
      this.readyState = OPEN
      this._stats.reset("websocket")
      this._stats.fallbackReason = reason
      this._emitStats({immediate: true})
      this.onopen()
    }

    ws.onerror = err => {
      if(this.readyState === CLOSED){ return }
      this.onerror(err)
    }

    ws.onmessage = event => {
      if(this.readyState === CLOSED){ return }
      const size = typeof event.data === "string"
        ? event.data.length
        : (event.data && event.data.byteLength) || 0
      this._stats.frames += 1
      this._stats.bytes += size
      this._stats.lanes[0] = this._stats.lanes[0] || {frames: 0, bytes: 0}
      this._stats.lanes[0].frames += 1
      this._stats.lanes[0].bytes += size
      this._emitStats()
      this.onmessage(event)
    }

    ws.onclose = event => {
      if(this.readyState === CLOSED){ return }
      this._clearStatsTimer()
      this._detachNetworkListeners()
      this.readyState = CLOSED
      this.onclose(event || {code: 1006, reason: "", wasClean: false})
    }
  }

  _writeUpload(frame){
    const attemptId = this._attemptId
    const frameLen = frame.length
    this._bufferedAmount += frameLen
    this._uploadWriteQueue = this._uploadWriteQueue
      .then(async () => {
        if(!this._isAttemptActive(attemptId) || this.readyState !== OPEN){ return }
        const writer = await this._ensureUploadWriter(attemptId)
        if(!this._isAttemptActive(attemptId) || this.readyState !== OPEN){ return }
        const target = writer || this.writer
        await target.write(frame)
      })
      .catch(error => {
        this._uploadWriter = null
        this._uploadStreamPromise = null
        if(this._isAttemptActive(attemptId) && this.readyState === OPEN){
          this.fail(error)
        }
      })
      .finally(() => {
        this._bufferedAmount = Math.max(0, this._bufferedAmount - frameLen)
      })
  }

  _ensureUploadWriter(attemptId){
    if(this._uploadWriter){ return Promise.resolve(this._uploadWriter) }
    if(!this._uploadStreamPromise){
      this._uploadStreamPromise = this.transport.createBidirectionalStream()
        .then(stream => {
          if(!this._isAttemptActive(attemptId)){
            closeWritableQuietly(stream && stream.writable)
            return null
          }
          this._uploadStream = stream
          this._uploadWriter = stream.writable.getWriter()
          return this._uploadWriter
        })
        .catch(() => {
          this._uploadStreamPromise = null
          return null
        })
    }
    return this._uploadStreamPromise
  }

  _emitStats({immediate = false} = {}){
    if(typeof this._config.onStats !== "function"){ return }
    if(this._statsThrottleMs <= 0 || immediate){
      this._clearStatsTimer()
      this._invokeOnStats()
      return
    }
    this._statsDirty = true
    if(this._statsTimer === null){
      this._statsTimer = setTimeout(() => {
        this._statsTimer = null
        if(this._statsDirty){
          this._statsDirty = false
          this._invokeOnStats()
        }
      }, this._statsThrottleMs)
    }
  }

  _invokeOnStats(){
    try {
      this._config.onStats(this.getStats())
    } catch(_e){
      // User diagnostic hook errors must not break transport I/O.
    }
  }

  _clearStatsTimer(){
    this._statsDirty = false
    if(this._statsTimer !== null){
      clearTimeout(this._statsTimer)
      this._statsTimer = null
    }
  }

  _dispatchTextFrame(lane, text){
    if(lane !== 0){
      this.onmessage({data: text})
      this._flushBarriers()
      return
    }

    const barrier = unwrapBarrierText(text)
    if(barrier){
      this._stats.causalBarriers += 1
      this._emitStats()
      const {waitMap, innerData} = barrier
      if(this._barrierQueue.length === 0 && this._isBarrierSatisfied(waitMap)){
        this.onmessage({data: innerData})
      } else {
        this._enqueueBarrier(waitMap, innerData)
      }
      return
    }

    if(this._barrierQueue.length === 0){
      this.onmessage({data: text})
    } else {
      this._enqueueBarrier(null, text)
    }
  }

  _isBarrierSatisfied(waitMap){
    if(!waitMap){ return true }
    for(const [laneKey, neededSeq] of Object.entries(waitMap)){
      const laneNum = Number(laneKey)
      if(this._closedLanes.has(laneNum)){ continue }
      const seen = this._laneRecvSeq[laneNum] || 0
      if(seen < Number(neededSeq)){ return false }
    }
    return true
  }

  _enqueueBarrier(waitMap, data){
    while(this._barrierQueue.length >= this._maxBarrierQueue){
      const oldest = this._barrierQueue.shift()
      if(oldest.timer !== null){ clearTimeout(oldest.timer) }
      this.onmessage({data: oldest.data})
    }

    const entry = {waitMap, data, timer: null}
    if(waitMap && this._barrierTimeoutMs > 0){
      entry.timer = setTimeout(() => {
        entry.timer = null
        entry.waitMap = null
        this._stats.causalTimeouts += 1
        this._emitStats()
        this._flushBarriers()
      }, this._barrierTimeoutMs)
    }
    this._barrierQueue.push(entry)
  }

  _flushBarriers(){
    while(this._barrierQueue.length > 0){
      const head = this._barrierQueue[0]
      if(!this._isBarrierSatisfied(head.waitMap)){ break }
      this._barrierQueue.shift()
      if(head.timer !== null){ clearTimeout(head.timer) }
      this.onmessage({data: head.data})
    }
  }

  _clearBarriers(){
    while(this._barrierQueue.length > 0){
      const entry = this._barrierQueue.shift()
      if(entry.timer !== null){ clearTimeout(entry.timer) }
    }
  }
}

function deriveUrls(endPoint, config, hasAuthToken){
  const originBase = (typeof globalThis.location === "object" && globalThis.location && globalThis.location.href)
    ? globalThis.location.href
    : "https://localhost"

  const endUrl = new URL(endPoint, originBase)

  // Retain the original ws/wss endPoint verbatim when phoenix.js gave us one.
  let wsUrl
  if(config.wsUrl){
    const customWs = new URL(config.wsUrl, originBase)
    if(customWs.protocol === "http:"){ customWs.protocol = "ws:" }
    if(customWs.protocol === "https:"){ customWs.protocol = "wss:" }
    copyMissingSearchParams(endUrl.searchParams, customWs.searchParams)
    wsUrl = customWs.toString()
  } else if(endUrl.protocol === "ws:" || endUrl.protocol === "wss:"){
    wsUrl = endPoint
  } else {
    const fallbackWs = new URL(endUrl.toString())
    fallbackWs.protocol = fallbackWs.protocol === "http:" ? "ws:" : "wss:"
    fallbackWs.pathname = replaceTransportSuffix(fallbackWs.pathname, "/webtransport", "/websocket")
    wsUrl = fallbackWs.toString()
  }

  let wtTarget
  if(config.wtUrl){
    wtTarget = new URL(config.wtUrl, toHttpsUrl(endUrl))
    if(wtTarget.protocol === "ws:" || wtTarget.protocol === "wss:" || wtTarget.protocol === "http:"){
      wtTarget.protocol = "https:"
    }
    if(wtTarget.pathname === "/" && endUrl.pathname !== "/"){
      wtTarget.pathname = replaceTransportSuffix(endUrl.pathname, "/websocket", "/webtransport")
    }
    copyMissingSearchParams(endUrl.searchParams, wtTarget.searchParams)
  } else {
    wtTarget = toHttpsUrl(endUrl)
    wtTarget.pathname = replaceTransportSuffix(wtTarget.pathname, "/websocket", "/webtransport")
  }

  if(hasAuthToken && !wtTarget.searchParams.has("wt_auth")){
    wtTarget.searchParams.set("wt_auth", "1")
  }

  return {wsUrl, wtUrl: wtTarget.toString()}
}

function toHttpsUrl(url){
  const copy = new URL(url.toString())
  copy.protocol = "https:"
  return copy
}

function replaceTransportSuffix(pathname, fromSuffix, toSuffix){
  if(pathname.endsWith(fromSuffix)){
    return pathname.slice(0, -fromSuffix.length) + toSuffix
  }
  return pathname
}

function copyMissingSearchParams(source, target){
  const existingKeys = new Set()
  for(const key of target.keys()){ existingKeys.add(key) }
  for(const [key, value] of source.entries()){
    if(!existingKeys.has(key)){
      target.append(key, value)
    }
  }
}

function extractAuthProtocol(protocols){
  if(typeof protocols === "string"){
    return protocols.startsWith(AUTH_TOKEN_PREFIX) ? protocols : null
  }
  if(Array.isArray(protocols)){
    return protocols.find(p => typeof p === "string" && p.startsWith(AUTH_TOKEN_PREFIX)) || null
  }
  return null
}

function toUint8Array(data){
  if(data instanceof Uint8Array){ return data }
  if(ArrayBuffer.isView(data)){
    return new Uint8Array(data.buffer, data.byteOffset, data.byteLength)
  }
  return new Uint8Array(data)
}

function encodeFrame(type, payload){
  const frame = new Uint8Array(5 + payload.length)
  writeUint32(frame, 0, payload.length + 1)
  frame[4] = type
  frame.set(payload, 5)
  return frame
}

function closeWritableQuietly(writable){
  if(writable && typeof writable.close === "function"){
    try { writable.close().catch(() => {}) } catch(_e){}
  }
}

function safeSessionStorage(){
  try {
    return typeof globalThis.sessionStorage === "object" ? globalThis.sessionStorage : null
  } catch(_e){
    return null
  }
}

function numberOr(value, fallback){
  return typeof value === "number" && Number.isFinite(value) ? value : fallback
}

function hexToBytes(hex){
  const clean = String(hex).replace(/[:\s]/g, "")
  const out = new Uint8Array(clean.length / 2)
  for(let i = 0; i < out.length; i++){ out[i] = parseInt(clean.substr(i * 2, 2), 16) }
  return out
}

function unwrapBarrierText(text){
  if(!text.startsWith(BARRIER_PREFIX)){ return null }

  // Fast path for Lanes.encode_barrier/2 wire format:
  //   ["__wt_barrier",{"1":5,"2":3},<original_json>]
  // Parses only the small waitMap object and slices the inner JSON verbatim.
  if(text.endsWith("]") && text.charCodeAt(BARRIER_PREFIX.length) === 123){
    const closeBrace = text.indexOf("}", BARRIER_PREFIX.length)
    if(closeBrace !== -1 && text.charCodeAt(closeBrace + 1) === 44){
      try {
        const waitMap = JSON.parse(text.slice(BARRIER_PREFIX.length, closeBrace + 1))
        if(waitMap && typeof waitMap === "object" && !Array.isArray(waitMap)){
          const innerData = text.slice(closeBrace + 2, -1)
          if(innerData.length > 0){
            return {waitMap, innerData}
          }
        }
      } catch(_e){
        // Fall through to full JSON.parse fallback.
      }
    }
  }

  try {
    const parsed = JSON.parse(text)
    if(
      Array.isArray(parsed) &&
      parsed[0] === "__wt_barrier" &&
      parsed.length === 3 &&
      parsed[1] &&
      typeof parsed[1] === "object" &&
      !Array.isArray(parsed[1])
    ){
      return {waitMap: parsed[1], innerData: JSON.stringify(parsed[2])}
    }
  } catch(_e){
    // Not a valid barrier envelope; treat as ordinary frame.
  }

  return null
}

// Cursor-indexed FIFO chunk buffer providing amortized O(1) dequeue.
class ChunkQueue {
  constructor(){
    this.chunks = []
    this.head = 0
    this.length = 0
  }

  push(chunk){
    if(chunk && chunk.length > 0){
      this.chunks.push(chunk)
      this.length += chunk.length
    }
  }

  peekUint32(){
    const first = this.chunks[this.head]
    if(first.length >= 4){
      return readUint32(first, 0)
    }
    const buf = new Uint8Array(4)
    let filled = 0
    for(let i = this.head; i < this.chunks.length && filled < 4; i++){
      const chunk = this.chunks[i]
      const want = 4 - filled
      if(chunk.length <= want){
        buf.set(chunk, filled)
        filled += chunk.length
      } else {
        buf.set(chunk.subarray(0, want), filled)
        filled += want
      }
    }
    return readUint32(buf, 0)
  }

  take(n){
    if(n === 0){ return new Uint8Array(0) }
    const first = this.chunks[this.head]
    if(first.length === n){
      this.head += 1
      this.length -= n
      this._compactIfNeeded()
      return first
    }
    const out = new Uint8Array(n)
    let filled = 0
    while(filled < n){
      const chunk = this.chunks[this.head]
      const want = n - filled
      if(chunk.length <= want){
        out.set(chunk, filled)
        filled += chunk.length
        this.head += 1
      } else {
        out.set(chunk.subarray(0, want), filled)
        this.chunks[this.head] = chunk.subarray(want)
        filled += want
      }
    }
    this.length -= n
    this._compactIfNeeded()
    return out
  }

  _compactIfNeeded(){
    if(this.head === this.chunks.length){
      this.chunks.length = 0
      this.head = 0
    } else if(this.head >= 64 && this.head * 2 >= this.chunks.length){
      this.chunks = this.chunks.slice(this.head)
      this.head = 0
    }
  }
}

function readUint32(buf, offset){
  return ((buf[offset] << 24) >>> 0) + (buf[offset + 1] << 16) + (buf[offset + 2] << 8) + buf[offset + 3]
}

function writeUint32(buf, offset, value){
  buf[offset] = (value >>> 24) & 0xff
  buf[offset + 1] = (value >>> 16) & 0xff
  buf[offset + 2] = (value >>> 8) & 0xff
  buf[offset + 3] = value & 0xff
}
