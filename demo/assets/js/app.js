import "phoenix_html"
import {Socket} from "phoenix"
import {LiveSocket} from "phoenix_live_view"
import {hooks as colocatedHooks} from "phoenix-colocated/wt_demo"
import topbar from "../vendor/topbar"
// A hex install resolves this as "phoenix_wtransport" via NODE_PATH=deps;
// the demo uses the library from the repo root by path.
import WebTransportTransport from "../../../assets/js/phoenix_wtransport.js"
import MeteredWebSocket, {stats as wsStats} from "./metered_websocket"
import {hooks as meterHooks, setStats, setAuxStats} from "./meters"

const csrfToken = document.querySelector("meta[name='csrf-token']").getAttribute("content")
const meta = name => {
  const el = document.querySelector(`meta[name='${name}']`)
  return el && el.getAttribute("content")
}

// The transport is chosen per page from ?transport=wt|ws so the same bundle
// serves both halves of the comparison.
const useWebTransport = new URLSearchParams(location.search).get("transport") === "wt"

let liveSocket
if(useWebTransport){
  const wtUrl = meta("wt-url")
  const certHash = meta("wt-cert-hash")
  const wtTransport = WebTransportTransport.configure({
    wtUrl,
    certHash,
    handshakeTimeoutMs: 1800,
    onStats: snapshot => setStats(snapshot),
    onFallback: info => {
      console.warn("[wt_demo] fell back to WebSocket:", info.reason)
      setAuxStats({fallbackReason: info.reason, mode: info.mode})
    }
  })

  liveSocket = new LiveSocket("/live", Socket, {
    transport: wtTransport,
    longPollFallbackMs: 5000,
    params: {_csrf_token: csrfToken},
    hooks: {...colocatedHooks, ...meterHooks},
  })

  connectAuxTelemetrySocket({wtUrl, certHash})
} else {
  setStats(wsStats)
  liveSocket = new LiveSocket("/live", Socket, {
    transport: MeteredWebSocket,
    params: {_csrf_token: csrfToken},
    hooks: {...colocatedHooks, ...meterHooks},
  })
}

async function connectAuxTelemetrySocket({wtUrl, certHash}){
  let mintedToken = null
  try {
    const resp = await fetch("/_wt/token", {
      method: "POST",
      headers: {"x-csrf-token": csrfToken}
    })
    if(resp.ok){
      const json = await resp.json()
      mintedToken = json.token
    }
  } catch(_err){
    // Ignore when endpoint is offline
  }

  let socketWtUrl = null
  if(wtUrl){
    const parsed = new URL(wtUrl)
    parsed.pathname = "/socket/webtransport"
    socketWtUrl = parsed.toString()
  }

  let dgrams = 0
  const auxTransport = WebTransportTransport.configure({
    wtUrl: socketWtUrl,
    certHash,
    handshakeTimeoutMs: 1800,
    cooldownKey: "wt:aux_cooldown_until",
    onStats: s => setAuxStats({auxMode: s.mode, dgramsReceived: s.datagramsReceived})
  })

  const auxSocket = new Socket("/socket", {
    transport: auxTransport,
    longPollFallbackMs: 5000,
    authToken: mintedToken ? () => mintedToken : undefined
  })
  auxSocket.connect()

  const channel = auxSocket.channel("telemetry:lobby", {})
  channel.on("dgram_tick", () => {
    dgrams += 1
    setAuxStats({dgrams})
  })
  channel.join().receive("ok", reply => {
    setAuxStats({
      authVerified: Boolean(reply && reply.token_verified),
      auxJoined: true
    })
  })
}

topbar.config({barColors: {0: "#29d"}, shadowColor: "rgba(0, 0, 0, .3)"})
window.addEventListener("phx:page-loading-start", _info => topbar.show(300))
window.addEventListener("phx:page-loading-stop", _info => topbar.hide())

liveSocket.connect()
window.liveSocket = liveSocket

if (process.env.NODE_ENV === "development") {
  window.addEventListener("phx:live_reload:attached", ({detail: reloader}) => {
    reloader.enableServerLogs()
    window.liveReloader = reloader
  })
}
