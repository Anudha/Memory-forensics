#!/usr/bin/env python3
"""
trace_mojo_leaks.py

Requires:
  pip install websockets requests

Usage:
  python trace_mojo_leaks.py \
    --chrome /path/to/chrome \
    --url https://example.com \
    --iterations 20 \
    --out mojo_trace.json
"""

import argparse
import json
import os
import shutil
import subprocess
import tempfile
import time
import requests
import websockets
import asyncio


TRACE_CATEGORIES = ",".join([
    "mojom",
    "mojo",
    "mojo_channel",
    "memory-infra",
    "disabled-by-default-memory-infra",
    "disabled-by-default-memory-infra.v8.code_stats",
    "disabled-by-default-mojo",
    "disabled-by-default-mojo.ipcz",
    "toplevel",
    "blink",
    "renderer.scheduler",
    "browser",
])


async def cdp(ws_url, method, params=None):
    async with websockets.connect(ws_url, max_size=None) as ws:
        msg_id = 1

        async def call(method, params=None):
            nonlocal msg_id
            payload = {
                "id": msg_id,
                "method": method,
                "params": params or {},
            }
            msg_id += 1
            await ws.send(json.dumps(payload))

            while True:
                msg = json.loads(await ws.recv())
                if msg.get("id") == payload["id"]:
                    if "error" in msg:
                        raise RuntimeError(msg["error"])
                    return msg.get("result")

        await call("Tracing.start", {
            "categories": TRACE_CATEGORIES,
            "options": "record-continuously",
            "transferMode": "ReturnAsStream",
            "traceConfig": {
                "recordMode": "recordContinuously",
                "includedCategories": TRACE_CATEGORIES.split(","),
                "memoryDumpConfig": {
                    "triggers": [
                        {
                            "mode": "detailed",
                            "periodic_interval_ms": 1000,
                        }
                    ]
                },
            },
        })

        await call("Page.enable")
        await call("Runtime.enable")

        return call


async def run_trace(ws_url, url, iterations, out_file):
    async with websockets.connect(ws_url, max_size=None) as ws:
        msg_id = 1

        async def call(method, params=None):
            nonlocal msg_id
            payload = {
                "id": msg_id,
                "method": method,
                "params": params or {},
            }
            msg_id += 1
            await ws.send(json.dumps(payload))

            while True:
                msg = json.loads(await ws.recv())
                if msg.get("id") == payload["id"]:
                    if "error" in msg:
                        raise RuntimeError(msg["error"])
                    return msg.get("result")
                elif msg.get("method") == "Tracing.tracingComplete":
                    return msg["params"]

        await call("Page.enable")
        await call("Runtime.enable")

        await call("Tracing.start", {
            "transferMode": "ReturnAsStream",
            "traceConfig": {
                "recordMode": "recordContinuously",
                "includedCategories": TRACE_CATEGORIES.split(","),
                "memoryDumpConfig": {
                    "triggers": [
                        {
                            "mode": "detailed",
                            "periodic_interval_ms": 1000,
                        }
                    ]
                },
            },
        })

        for i in range(iterations):
            print(f"[{i + 1}/{iterations}] loading {url}")
            await call("Page.navigate", {"url": url})
            time.sleep(2)

            # Force GC where possible.
            try:
                await call("HeapProfiler.collectGarbage")
            except Exception:
                pass

            # Ask Chromium for a memory dump.
            try:
                await call("Tracing.requestMemoryDump", {
                    "deterministic": False,
                    "levelOfDetail": "detailed",
                })
            except Exception:
                pass

            time.sleep(1)

        result = await call("Tracing.end")

        # Wait for tracingComplete event.
        stream_handle = None
        while True:
            msg = json.loads(await ws.recv())
            if msg.get("method") == "Tracing.tracingComplete":
                stream_handle = msg["params"]["stream"]
                break

        chunks = []
        while True:
            res = await call("IO.read", {"handle": stream_handle})
            chunks.append(res.get("data", ""))
            if res.get("eof"):
                break

        await call("IO.close", {"handle": stream_handle})

        with open(out_file, "w", encoding="utf-8") as f:
            f.write("".join(chunks))

        print(f"Trace written to {out_file}")


def get_page_ws_url(port):
    version = requests.get(f"http://127.0.0.1:{port}/json/version").json()
    browser_ws = version["webSocketDebuggerUrl"]

    pages = requests.get(f"http://127.0.0.1:{port}/json").json()
    if not pages:
        raise RuntimeError("No DevTools pages found")

    return pages[0]["webSocketDebuggerUrl"]


def analyze_trace(path):
    with open(path, "r", encoding="utf-8") as f:
        trace = json.load(f)

    events = trace.get("traceEvents", trace if isinstance(trace, list) else [])

    mojo_events = []
    memory_events = []

    for e in events:
        cat = e.get("cat", "")
        name = e.get("name", "")

        if "mojo" in cat.lower() or "mojo" in name.lower():
            mojo_events.append(e)

        if "memory" in cat.lower() or name in {
            "periodic_interval",
            "explicitly_triggered",
            "GlobalMemoryDump",
        }:
            memory_events.append(e)

    print()
    print("=== Trace Summary ===")
    print(f"Total events: {len(events)}")
    print(f"Mojo-related events: {len(mojo_events)}")
    print(f"Memory-related events: {len(memory_events)}")

    top_mojo_names = {}
    for e in mojo_events:
        name = e.get("name", "<unknown>")
        top_mojo_names[name] = top_mojo_names.get(name, 0) + 1

    print()
    print("Top Mojo event names:")
    for name, count in sorted(top_mojo_names.items(), key=lambda x: x[1], reverse=True)[:25]:
        print(f"  {count:6d}  {name}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--chrome", required=True, help="Path to Chromium/Chrome binary")
    parser.add_argument("--url", required=True)
    parser.add_argument("--iterations", type=int, default=20)
    parser.add_argument("--port", type=int, default=9222)
    parser.add_argument("--out", default="mojo_trace.json")
    parser.add_argument("--keep-profile", action="store_true")

    args = parser.parse_args()

    profile_dir = tempfile.mkdtemp(prefix="chrome-mojo-trace-")

    cmd = [
        args.chrome,
        f"--remote-debugging-port={args.port}",
        f"--user-data-dir={profile_dir}",
        "--no-first-run",
        "--no-default-browser-check",
        "--disable-background-networking",
        "--enable-precise-memory-info",
        "--js-flags=--expose-gc",
        "about:blank",
    ]

    print("Launching Chromium:")
    print(" ".join(cmd))

    proc = subprocess.Popen(cmd)

    try:
        time.sleep(3)
        ws_url = get_page_ws_url(args.port)
        asyncio.run(run_trace(ws_url, args.url, args.iterations, args.out))
        analyze_trace(args.out)

        print()
        print("Open the trace here:")
        print("  chrome://tracing")
        print("or:")
        print("  https://ui.perfetto.dev")
        print()
        print("Useful searches inside trace:")
        print("  mojo")
        print("  Mojo")
        print("  MessagePipe")
        print("  DataPipe")
        print("  InterfaceEndpoint")
        print("  memory-infra")
        print("  malloc")
        print("  partition_alloc")

    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()

        if args.keep_profile:
            print(f"Profile kept at: {profile_dir}")
        else:
            shutil.rmtree(profile_dir, ignore_errors=True)


if __name__ == "__main__":
    main()
