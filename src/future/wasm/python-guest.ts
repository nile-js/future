/**
 * Embedded Python guest bootstrap executed inside the WASM Python sandbox.
 *
 * Loads `/workspace/_future_user.py` and dispatches incoming messages to
 * `on_message(self, msg, ctx)` (or a custom `entry` name). Exposes idiomatic
 * `self.id`, `self.send(msg, data=None)`, `self.receive(msg, data=None)`, `ctx.is_cancelled`, `ctx.stop()`.
 * Speaks `\x1e`-prefixed NDJSON over stdout so user `print()` stays harmless.
 */

import { WASM_FRAME_PREFIX } from "./protocol";

/** Build the `/workspace/_future_guest.py` script for a Python WASM isolate. */
export function buildPythonGuestBootstrap(params?: { readonly entry?: string }): string {
  const prefixJson = JSON.stringify(WASM_FRAME_PREFIX);
  const entryJson = JSON.stringify(params?.entry ?? "on_message");

  return `import importlib.util
import inspect
import json
import sys
import traceback

FRAME_PREFIX = ${prefixJson}
ENTRY_NAME = ${entryJson}


def _write_frame(payload):
    body = {"v": 1}
    body.update(payload)
    sys.stdout.write(FRAME_PREFIX + json.dumps(body) + "\\n")
    sys.stdout.flush()


class _Terminate(Exception):
    pass


class _WasmSelf:
    def __init__(self, wasm_id, self_queue):
        self.id = wasm_id
        self._queue = self_queue

    def send(self, msg, data=None):
        frame = {"type": "SEND", "msg": str(msg)}
        if data is not None:
            frame["data"] = data
        _write_frame(frame)
        return {"ok": True}

    def receive(self, msg, data=None):
        envelope = {"msg": str(msg), "from": self.id}
        if data is not None:
            envelope["data"] = data
        self._queue.append(envelope)
        return {"ok": True}


class _WasmContext:
    def __init__(self):
        self.is_cancelled = False

    def stop(self):
        self.is_cancelled = True
        _write_frame({"type": "CLOSED"})
        raise _Terminate()


def _load_handler():
    spec = importlib.util.spec_from_file_location("_future_user", "/workspace/_future_user.py")
    if spec is None or spec.loader is None:
        raise RuntimeError("Could not load Python script at /workspace/_future_user.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    fn = getattr(module, ENTRY_NAME, None)
    if fn is None or not callable(fn):
        raise RuntimeError(f"Handler function '{ENTRY_NAME}' not found in Python script")
    return fn


def _invoke(fn, self_obj, msg, ctx):
    params = inspect.signature(fn).parameters
    count = len(params)
    if count >= 3:
        fn(self_obj, msg, ctx)
    elif count == 2:
        fn(self_obj, msg)
    else:
        fn(msg)


def main():
    try:
        handler = _load_handler()
    except Exception as exc:
        _write_frame({"type": "ERROR", "error": str(exc)})
        sys.exit(1)

    wasm_id = ""
    ctx = _WasmContext()
    _write_frame({"type": "READY"})

    for raw_line in sys.stdin:
        line = raw_line.strip()
        if not line:
            continue
        try:
            frame = json.loads(line)
            kind = frame.get("type")
            if kind == "INIT":
                wasm_id = str(frame.get("id", ""))
                continue
            if kind == "CLOSE":
                ctx.is_cancelled = True
                _write_frame({"type": "CLOSED"})
                break
            if kind == "MSG":
                self_queue = []
                self_obj = _WasmSelf(wasm_id, self_queue)
                _invoke(handler, self_obj, frame.get("msg"), ctx)
                while self_queue and not ctx.is_cancelled:
                    _invoke(handler, self_obj, self_queue.pop(0), ctx)
        except _Terminate:
            break
        except Exception as exc:
            detail = f"{type(exc).__name__}: {exc}"
            _write_frame({"type": "ERROR", "error": detail})
            sys.exit(1)


if __name__ == "__main__":
    main()
`;
}
