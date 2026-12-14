export type WebTransportMode = "webtransport" | "websocket"

export type WebTransportFallbackReason =
  | "unsupported"
  | "cert_hash_unsupported"
  | "cooldown"
  | "timeout"
  | "error"
  | "closed_before_open"

export interface WebTransportLaneStats {
  frames: number
  bytes: number
}

export interface WebTransportStats {
  transport: WebTransportMode
  mode: WebTransportMode
  fallbackReason: WebTransportFallbackReason | null
  frames: number
  bytes: number
  sentFrames: number
  sentBytes: number
  uploadFrames: number
  uploadBytes: number
  datagramsSent: number
  datagramsReceived: number
  datagramFallbacks: number
  causalBarriers: number
  causalTimeouts: number
  lanes: Record<string, WebTransportLaneStats>
}

export interface WebTransportFallbackInfo {
  reason: WebTransportFallbackReason
  mode: "websocket"
  wtUrl: string
  wsUrl: string
  error: unknown
}

export interface WebTransportStorageLike {
  getItem(key: string): string | null
  setItem(key: string, value: string): void
  removeItem(key: string): void
}

export interface WebTransportTransportConfig {
  /** Explicit WebTransport HTTPS endpoint URL (e.g. `https://quic.example.com:4433/live`). */
  wtUrl?: string
  /** Optional explicit WebSocket fallback URL (defaults to the URL provided by `phoenix.js`). */
  wsUrl?: string
  /** Hex SHA-256 fingerprint for self-signed 13-day ECDSA dev certs (`serverCertificateHashes`). */
  certHash?: string | null
  /** Milliseconds to wait for WebTransport handshake + bidi stream before silent WebSocket fallback (default `1800`). */
  handshakeTimeoutMs?: number
  /** Circuit-breaker cooldown duration in milliseconds after a pre-OPEN WebTransport failure (default `300000`). */
  cooldownMs?: number
  /** Storage key used for the fallback cooldown circuit breaker (default `"wt:cooldown_until"`). */
  cooldownKey?: string
  /** Clear the fallback cooldown automatically on browser `online` / `navigator.connection` change events (default `true`). */
  resetCooldownOnNetworkChange?: boolean
  /** Byte threshold above which client binary sends use a dedicated upload bidi stream (default `4096`). */
  uploadStreamThreshold?: number
  /** Safety timeout in milliseconds for causal barrier frames on lane 0 (default `250`). */
  barrierTimeoutMs?: number
  /** Maximum queued causal barrier frames before draining oldest (default `64`). */
  maxBarrierQueue?: number
  /** Coalesce `onStats` callbacks over this interval in milliseconds (`0` = immediate, default `0`). */
  statsThrottleMs?: number
  /** Custom storage backend for cooldown state, or `null` to disable persistence. */
  storage?: WebTransportStorageLike | null
  /** Override capability detection for `WebTransport` `serverCertificateHashes`. */
  supportsServerCertificateHashes?: boolean | (() => boolean)
  /** Optional custom `WebTransport` constructor (primarily for testing). */
  WebTransport?: typeof globalThis.WebTransport
  /** Optional custom `WebSocket` constructor (primarily for testing). */
  WebSocket?: typeof globalThis.WebSocket
  /** Invoked with cloned per-instance transport stats snapshots. */
  onStats?: (snapshot: WebTransportStats) => void
  /** Invoked when a session silently falls back from WebTransport to WebSocket. */
  onFallback?: (info: WebTransportFallbackInfo) => void
}

export interface WebTransportMessageEvent {
  data: string | ArrayBuffer
}

export interface WebTransportCloseEvent {
  code: number
  reason: string
  wasClean: boolean
}

export interface WebTransportLiveStatsView extends WebTransportStats {
  reset(): void
}

export const stats: WebTransportLiveStatsView

export default class WebTransportTransport {
  static certHash: string | null

  static configure(
    config?: WebTransportTransportConfig
  ): new (endPoint: string, protocols?: string | string[]) => WebTransportTransport

  readyState: 0 | 1 | 2 | 3
  skipHeartbeat: boolean
  readonly bufferedAmount: number
  binaryType: BinaryType
  url: string
  wsUrl: string
  wtUrl: string
  readonly mode: WebTransportMode

  onopen: () => void
  onerror: (error: unknown) => void
  onmessage: (event: WebTransportMessageEvent) => void
  onclose: (event: WebTransportCloseEvent) => void

  constructor(
    endPoint: string,
    protocols?: string | string[],
    config?: WebTransportTransportConfig
  )

  getStats(): WebTransportStats
  send(data: string | ArrayBuffer | ArrayBufferView): void
  sendDatagram(data: string | ArrayBuffer | ArrayBufferView): void
  close(code?: number, reason?: string): void
}
