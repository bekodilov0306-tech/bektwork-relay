"use strict";

const http = require("http");
const { WebSocketServer, WebSocket } = require("ws");

const PORT = Number(process.env.PORT || 8080);

function normalizeSymbol(exchange, raw) {
  const s = (raw || "BTCUSDT").trim().toUpperCase();
  if (exchange === "okx" && !s.includes("-")) {
    if (s.endsWith("USDT") && s.length > 4) return `${s.slice(0, -4)}-USDT-SWAP`;
    if (s.endsWith("USDC") && s.length > 4) return `${s.slice(0, -4)}-USDC-SWAP`;
    return `${s}-USDT-SWAP`;
  }
  return s;
}

function sendJson(res, status, data) {
  const body = JSON.stringify(data);
  res.writeHead(status, {
    "Content-Type": "application/json; charset=utf-8",
    "Access-Control-Allow-Origin": "*"
  });
  res.end(body);
}

async function fetchSymbols(exchange) {
  if (exchange === "binance-futures") {
    const r = await fetch("https://fapi.binance.com/fapi/v1/exchangeInfo");
    const j = await r.json();
    return (j.symbols || [])
      .filter((s) => s.status === "TRADING" && s.symbol.endsWith("USDT"))
      .map((s) => s.symbol)
      .sort();
  }
  if (exchange === "binance-spot") {
    const r = await fetch("https://api.binance.com/api/v3/exchangeInfo");
    const j = await r.json();
    return (j.symbols || [])
      .filter((s) => s.status === "TRADING" && s.symbol.endsWith("USDT"))
      .map((s) => s.symbol)
      .sort();
  }
  if (exchange === "bybit") {
    const r = await fetch("https://api.bybit.com/v5/market/instruments-info?category=linear&limit=1000");
    const j = await r.json();
    return ((j.result && j.result.list) || [])
      .filter((s) => s.status === "Trading" && s.symbol.endsWith("USDT"))
      .map((s) => s.symbol)
      .sort();
  }
  if (exchange === "okx") {
    const r = await fetch("https://www.okx.com/api/v5/public/instruments?instType=SWAP");
    const j = await r.json();
    return (j.data || [])
      .filter((s) => s.state === "live" && s.instId.endsWith("-USDT-SWAP"))
      .map((s) => s.instId)
      .sort();
  }
  throw new Error("Unsupported exchange: " + exchange);
}

async function fetchHistory(exchange, rawSymbol) {
  const symbol = normalizeSymbol(exchange, rawSymbol);
  if (exchange === "binance-futures") {
    const r = await fetch(`https://fapi.binance.com/fapi/v1/aggTrades?symbol=${encodeURIComponent(symbol)}&limit=1000`);
    const rows = await r.json();
    return rows.map((d) => ({ id: d.a, p: Number(d.p), q: Number(d.q), t: d.T, buy: !d.m }));
  }
  if (exchange === "binance-spot") {
    const r = await fetch(`https://api.binance.com/api/v3/aggTrades?symbol=${encodeURIComponent(symbol)}&limit=1000`);
    const rows = await r.json();
    return rows.map((d) => ({ id: d.a, p: Number(d.p), q: Number(d.q), t: d.T, buy: !d.m }));
  }
  if (exchange === "bybit") {
    const r = await fetch(`https://api.bybit.com/v5/market/recent-trade?category=linear&symbol=${encodeURIComponent(symbol)}&limit=1000`);
    const j = await r.json();
    const list = ((j.result && j.result.list) || []).map((d) => ({
      id: d.execId,
      p: Number(d.price),
      q: Number(d.size),
      t: Number(d.time),
      buy: String(d.side).toLowerCase() === "buy"
    }));
    list.sort((a, b) => a.t - b.t);
    return list;
  }
  if (exchange === "okx") {
    const r = await fetch(`https://www.okx.com/api/v5/market/trades?instId=${encodeURIComponent(symbol)}&limit=500`);
    const j = await r.json();
    const list = (j.data || []).map((d) => ({
      id: d.tradeId,
      p: Number(d.px),
      q: Number(d.sz),
      t: Number(d.ts),
      buy: String(d.side).toLowerCase() === "buy"
    }));
    list.sort((a, b) => a.t - b.t);
    return list;
  }
  throw new Error("Unsupported exchange: " + exchange);
}

const server = http.createServer(async (req, res) => {
  try {
    const url = new URL(req.url || "/", `http://${req.headers.host || "localhost"}`);
    if (url.pathname === "/health") {
      return sendJson(res, 200, { ok: true, service: "bektwork-relay" });
    }
    if (url.pathname === "/symbols") {
      const exchange = url.searchParams.get("exchange") || "binance-futures";
      return sendJson(res, 200, await fetchSymbols(exchange));
    }
    if (url.pathname === "/history") {
      const exchange = url.searchParams.get("exchange") || "binance-futures";
      const symbol = url.searchParams.get("symbol") || "BTCUSDT";
      return sendJson(res, 200, await fetchHistory(exchange, symbol));
    }
    sendJson(res, 404, { error: "Not found" });
  } catch (err) {
    sendJson(res, 502, { error: err.message });
  }
});

const wss = new WebSocketServer({ server, path: "/ws" });

wss.on("connection", (client, req) => {
  const url = new URL(req.url || "/ws", `http://${req.headers.host || "localhost"}`);
  const exchange = url.searchParams.get("exchange") || "binance-futures";
  const symbol = normalizeSymbol(exchange, url.searchParams.get("symbol") || "BTCUSDT");

  let upstreamUrl;
  if (exchange === "binance-futures") {
    upstreamUrl = `wss://fstream.binance.com/market/stream?streams=${symbol.toLowerCase()}@aggTrade`;
  } else if (exchange === "binance-spot") {
    upstreamUrl = `wss://stream.binance.com:9443/ws/${symbol.toLowerCase()}@aggTrade`;
  } else if (exchange === "bybit") {
    upstreamUrl = "wss://stream.bybit.com/v5/public/linear";
  } else if (exchange === "okx") {
    upstreamUrl = "wss://ws.okx.com:8443/ws/v5/public";
  } else {
    client.close(1008, "Unsupported exchange");
    return;
  }

  const upstream = new WebSocket(upstreamUrl);
  let pingTimer = null;

  upstream.on("open", () => {
    if (exchange === "bybit") {
      upstream.send(JSON.stringify({ op: "subscribe", args: [`publicTrade.${symbol}`] }));
      pingTimer = setInterval(() => {
        if (upstream.readyState === WebSocket.OPEN) upstream.send(JSON.stringify({ op: "ping" }));
      }, 20000);
    } else if (exchange === "okx") {
      upstream.send(JSON.stringify({ op: "subscribe", args: [{ channel: "trades", instId: symbol }] }));
      pingTimer = setInterval(() => {
        if (upstream.readyState === WebSocket.OPEN) upstream.send("ping");
      }, 20000);
    }
  });

  upstream.on("message", (raw) => {
    if (client.readyState !== WebSocket.OPEN) return;
    const text = raw.toString();
    if (text === "pong") return;
    let msg;
    try { msg = JSON.parse(text); } catch { return; }

    if (exchange === "binance-futures" || exchange === "binance-spot") {
      const d = msg.data || msg;
      if (d.e !== "aggTrade") return;
      client.send(JSON.stringify({ id: d.a, p: Number(d.p), q: Number(d.q), t: d.T, buy: !d.m }));
    } else if (exchange === "bybit") {
      if (!msg.topic || !msg.topic.startsWith("publicTrade.") || !Array.isArray(msg.data)) return;
      for (const d of msg.data) {
        client.send(JSON.stringify({
          id: d.i,
          p: Number(d.p),
          q: Number(d.v),
          t: Number(d.T),
          buy: String(d.S).toLowerCase() === "buy"
        }));
      }
    } else if (exchange === "okx") {
      if (!msg.arg || msg.arg.channel !== "trades" || !Array.isArray(msg.data)) return;
      for (const d of msg.data) {
        client.send(JSON.stringify({
          id: d.tradeId,
          p: Number(d.px),
          q: Number(d.sz),
          t: Number(d.ts),
          buy: String(d.side).toLowerCase() === "buy"
        }));
      }
    }
  });

  const cleanup = () => {
    if (pingTimer) clearInterval(pingTimer);
    if (upstream.readyState === WebSocket.OPEN || upstream.readyState === WebSocket.CONNECTING) {
      upstream.close();
    }
    if (client.readyState === WebSocket.OPEN) {
      client.close();
    }
  };

  upstream.on("close", cleanup);
  upstream.on("error", cleanup);
  client.on("close", cleanup);
  client.on("error", cleanup);
});

server.listen(PORT, () => {
  console.log(`BekTwork relay server ishlayapti: http://0.0.0.0:${PORT}`);
});
