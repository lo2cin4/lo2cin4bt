"""The JSON subprocess protocol is UTF-8 independently of Windows locale."""
import json
import sys

from runtime_transport import rust_core_bridge as bridge


def test_native_service_factory_roundtrips_unicode_and_localized_errors(monkeypatch):
    script = (
        "import sys; raw=sys.stdin.buffer.readline(); "
        "raw.decode('utf-8'); sys.stdout.buffer.write(raw); "
        "sys.stderr.buffer.write('找不到指定的檔案'.encode('utf-8'))"
    )
    monkeypatch.setattr(bridge, "_rust_bin_command", lambda *a: [sys.executable, "-c", script])
    process = bridge._spawn_engine_service_process()
    sent = json.dumps({"message": "資料錯誤 🧪"}, ensure_ascii=False) + "\n"
    try:
        stdout, stderr = process.communicate(sent, timeout=10)
        assert process.returncode == 0
        assert json.loads(stdout) == json.loads(sent)
        assert stderr == "找不到指定的檔案"
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=10)
