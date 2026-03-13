import React, { useEffect, useMemo, useRef, useState } from "react";
import "./App.css";

const API_BASE = import.meta.env.VITE_API_BASE;

function wsUrlFromApiBase(apiBase) {
  // Prefer explicit WebSocket URL provided via docker-compose / Vite env
  const envWs = import.meta.env.VITE_WS_URL;
  if (envWs) {
    try {
      // If the env value is a full URL, return it as-is (ensure /ws path if omitted)
      const u = new URL(envWs);
      if (!u.pathname || u.pathname === "/") u.pathname = "/ws";
      return u.toString();
    } catch {
      // If it's not a full URL, treat it as a host/host:port string and build a ws URL
      const normalized = envWs.replace(/\/+$/, ""); // strip trailing slash
      const proto = normalized.startsWith("https") ? "wss:" : "ws:";
      return `${proto}//${normalized}/ws`;
    }
  }
}

export default function App() {
  const [samples, setSamples] = useState(200000);
  const [status, setStatus] = useState("connecting");
  const [jobId, setJobId] = useState(null);
  const [result, setResult] = useState(null);
  const [lastMessage, setLastMessage] = useState(null);

  const wsRef = useRef(null);
  const wsUrl = useMemo(() => wsUrlFromApiBase(API_BASE), []);

  useEffect(() => {
    console.debug("Connecting to WebSocket", wsUrl);
    const ws = new WebSocket(wsUrl);
    wsRef.current = ws;

    ws.onopen = () => {
      console.debug("WebSocket open");
      setStatus("ready");
    };

    ws.onclose = (evt) => {
      console.debug("WebSocket closed", evt);
      setStatus("disconnected");
    };

    ws.onerror = (evt) => {
      console.error("WebSocket error", evt);
      setStatus("error");
    };

    ws.onmessage = (evt) => {
      console.debug("WebSocket message", evt.data);
      const msg = JSON.parse(evt.data);
      setLastMessage(msg);

      if (msg.type === "started") {
        setJobId(msg.job_id);
        setResult(null);
        setStatus("running");
      }

      if (msg.type === "result") {
        setResult(msg);
        setStatus(msg.error ? "error" : "done");
      }
    };

    return () => {
      try {
        ws.close();
      } catch {}
    };
  }, [wsUrl]);

  function start() {
    const ws = wsRef.current;
    if (!ws || ws.readyState !== WebSocket.OPEN) return;

    console.debug("Sending start request", { samples });
    setStatus("running");
    setResult(null);
    setJobId(null);

    ws.send(JSON.stringify({ type: "start", samples }));
  }

  const canStart = status === "ready" || status === "done";

  return (
    <div className="app-container">
      <h2 className="app-heading">Pi via Kafka + PySpark (Realtime + PWA)</h2>

      <div className="controls">
        <label className="label">
          Samples:&nbsp;
          <input
            className="input-number"
            type="number"
            value={samples}
            min={1000}
            step={1000}
            onChange={(e) => setSamples(Number(e.target.value))}
          />
        </label>

        <button className="button" disabled={!canStart} onClick={start}>
          Run
        </button>

        <span className="status-text">
          <strong>Status:</strong> {status}
        </span>
      </div>

      {jobId && (
        <div className="job-info">
          <strong>Job:</strong> {jobId}
        </div>
      )}

      {result && (
        <div className="result-container">
          {result.error ? (
            <div className="result-item"><strong>Error:</strong> {result.error}</div>
          ) : (
            <>
              <div className="result-item"><strong>π:</strong> {result.pi}</div>
              <div className="result-item"><strong>Samples:</strong> {result.samples}</div>
              <div className="result-item"><strong>Elapsed:</strong> {result.elapsed_ms} ms</div>
            </>
          )}
        </div>
      )}

      {lastMessage && (
        <div className="last-message-container">
          <strong>Last message:</strong>
          <pre className="last-message-pre">
            {JSON.stringify(lastMessage, null, 2)}
          </pre>
        </div>
      )}
    </div>
  );
}