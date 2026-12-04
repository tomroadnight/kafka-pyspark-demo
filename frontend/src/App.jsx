import React, { useEffect, useMemo, useRef, useState } from "react";
import "./App.css";

function wsUrlFromApiBase() {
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

  const protocol = window.location.protocol === "https:" ? "wss:" : "ws:";
  if (window.location.port === "5173") {
    return `${protocol}//${window.location.hostname}:8000/ws`;
  }
  return `${protocol}//${window.location.host}/ws`;
}

export default function App() {
  const [samples, setSamples] = useState(200000);
  const [status, setStatus] = useState("connecting");
  const [jobId, setJobId] = useState(null);
  const [result, setResult] = useState(null);
  const [lastMessage, setLastMessage] = useState(null);

  const wsRef = useRef(null);
  const reconnectTimerRef = useRef(null);
  const jobTimeoutRef = useRef(null);
  const wsUrl = useMemo(() => wsUrlFromApiBase(), []);

  useEffect(() => {
    let reconnectAttempt = 0;
    let disposed = false;

    const clearJobTimeout = () => {
      if (jobTimeoutRef.current) {
        clearTimeout(jobTimeoutRef.current);
        jobTimeoutRef.current = null;
      }
    };

    const connect = () => {
      if (disposed) return;
      console.debug("Connecting to WebSocket", wsUrl);
      setStatus("connecting");
      const ws = new WebSocket(wsUrl);
      wsRef.current = ws;

      ws.onopen = () => {
        console.debug("WebSocket open");
        reconnectAttempt = 0;
        setStatus("ready");
      };

      ws.onclose = () => {
        console.debug("WebSocket closed");
        clearJobTimeout();
        if (!disposed) {
          setStatus("disconnected");
          reconnectAttempt += 1;
          const delay = Math.min(1000 * 2 ** (reconnectAttempt - 1), 10000);
          reconnectTimerRef.current = setTimeout(connect, delay);
        }
      };

      ws.onerror = () => {
        console.error("WebSocket error");
        setStatus("error");
      };

      ws.onmessage = (evt) => {
        console.debug("WebSocket message", evt.data);
        let msg;
        try {
          msg = JSON.parse(evt.data);
        } catch {
          setLastMessage({ type: "error", message: "server sent invalid JSON" });
          setResult({ error: "server sent invalid JSON" });
          setStatus("error");
          clearJobTimeout();
          return;
        }

        setLastMessage(msg);
        if (msg.type === "started") {
          setJobId(msg.job_id);
          setResult(null);
          setStatus("running");
        } else if (msg.type === "result") {
          clearJobTimeout();
          setResult(msg);
          setStatus(msg.error ? "error" : "done");
        } else if (msg.type === "error") {
          clearJobTimeout();
          setResult({ error: msg.message });
          if (msg.code !== "job_in_progress") {
            setJobId(null);
            setStatus("error");
          }
        }
      };
    };

    connect();

    return () => {
      disposed = true;
      if (reconnectTimerRef.current) clearTimeout(reconnectTimerRef.current);
      if (jobTimeoutRef.current) clearTimeout(jobTimeoutRef.current);
      try {
        wsRef.current?.close();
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
    if (jobTimeoutRef.current) clearTimeout(jobTimeoutRef.current);
    jobTimeoutRef.current = setTimeout(() => {
      setResult({ error: "job timed out waiting for a result" });
      setJobId(null);
      setStatus("error");
    }, 5 * 60 * 1000);
  }

  const canStart =
    wsRef.current?.readyState === WebSocket.OPEN && status !== "running";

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
            max={10000000}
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