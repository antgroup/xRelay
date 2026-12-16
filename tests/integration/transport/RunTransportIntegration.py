#!/usr/bin/env python3
"""Run isolated WS/WSS <-> QUIC integration; preserve logs and process exits."""
import argparse
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import tempfile
import time

ROOT = Path(__file__).resolve().parents[3]
HERE = Path(__file__).resolve().parent


def port(kind):
    with socket.socket(socket.AF_INET, kind) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def stop(process):
    if process.poll() is None:
        process.send_signal(signal.SIGTERM)
        try:
            process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
    return process.returncode


def ready(process, tcp_port):
    deadline = time.monotonic() + 15
    listening = False
    names = []
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError("Relay exited before becoming ready: %s" % process.returncode)
        if not listening:
            try:
                with socket.create_connection(("127.0.0.1", tcp_port), timeout=0.2):
                    listening = True
            except OSError:
                pass
        # libwebsockets can listen before the WebSocket service threads start.
        if listening:
            names = [entry.read_text().strip() for entry in Path('/proc/%d/task' % process.pid).glob('*/comm')]
            if (sum(name.startswith('quic-server-') for name in names) == 2 and names.count('quic-client') == 1
                    and names.count('udp-io') == 1 and sum(name.startswith('websocket-') for name in names) == 2):
                return names
        time.sleep(0.05)
    if not listening:
        raise RuntimeError("Relay did not start listening within 15 seconds")
    raise RuntimeError('unexpected UDP, QUIC server/client or WebSocket thread count after 15 seconds: ' + repr(names))


def native_exit(path):
    records = []
    for line in path.read_text(errors="replace").splitlines():
        try:
            value = json.loads(line)
        except ValueError:
            continue
        if isinstance(value, dict) and "helperExitCode" in value:
            records.append(value)
    if len(records) != 1 or records[0] != {"helperExitCode": 0, "helperSignal": None}:
        raise RuntimeError("Native helper did not exit cleanly: %s: %r" % (path, records))
    return records[0]


def run_mode(args, report, secure, cert, key, environment):
    mode = "wss" if secure else "ws"
    directory = report / mode
    directory.mkdir()
    udp_port, tcp_port = port(socket.SOCK_DGRAM), port(socket.SOCK_STREAM)
    conf = directory / "relay.conf"
    conf.write_text('''Relay = { id = "transport-integration"; };
Transport = {
  certFile = %s; certKey = %s;
  Quic = {
    listenAddress = "127.0.0.1"; listenPort = %d; threads = 2;
  };
  WebSocket = {
    listenAddress = "127.0.0.1"; listenPort = %d; threads = 2;
    tls = %s; path = "/moq";
  };
};
Log = { dir = %s; relayLevel = 2; };
''' % (json.dumps(str(cert)), json.dumps(str(key)), udp_port, tcp_port,
       "true" if secure else "false", json.dumps(str(directory / "logs"))))
    (directory / "logs").mkdir()
    outcome = {"mode": mode, "udpPort": udp_port, "tcpPort": tcp_port, "runs": []}
    with (directory / "relay.log").open("wb") as logfile:
        process = subprocess.Popen([str(args.build_dir / "relay"), "--config", str(conf)],
                                   cwd=directory, env=environment, stdout=logfile, stderr=subprocess.STDOUT)
        try:
            outcome['threads'] = ready(process, tcp_port)
            for publish_quic in (False, True):
                name = "quic-to-" + mode if publish_quic else mode + "-to-quic"
                native_log = directory / (name + ".native.log")
                websocket = {"transport": "websocket", "url": "%s://127.0.0.1:%d/moq" % (mode, tcp_port)}
                quic = {"transport": "quic", "url": "quic://127.0.0.1:%d" % udp_port,
                        "nativeCommand": [str(args.build_dir / "src/transport/native_moq_client"),
                                          "127.0.0.1", str(udp_port), "localhost"],
                        "nativeLog": str(native_log)}
                config = {"namespacePrefix": ["integration", "transport", name],
                          "publisher": dict(quic if publish_quic else websocket, uid="publisher"),
                          "subscriber": dict(websocket if publish_quic else quic, uid="subscriber"),
                          "cases": ["media", "datagram", "namespace", "fetch", "bidi"]}
                (directory / (name + ".json")).write_text(json.dumps(config, indent=2) + "\n")
                with (directory / (name + ".log")).open("wb") as runlog:
                    client = subprocess.Popen([args.node, str(HERE / "WebSocketMoqClientTest.integration.js")],
                                              stdin=subprocess.PIPE, stdout=runlog, stderr=subprocess.STDOUT,
                                              cwd=directory, env=environment, start_new_session=True)
                    try:
                        client.communicate(json.dumps(config).encode(), timeout=90)
                    except subprocess.TimeoutExpired:
                        # Kill the whole isolated client group, including its native child.
                        os.killpg(client.pid, signal.SIGKILL)
                        client.wait()
                        raise RuntimeError(name + " timed out")
                result = {"topology": name, "runnerExit": client.returncode}
                outcome["runs"].append(result)
                if client.returncode != 0:
                    raise RuntimeError(name + " failed; inspect " + str(directory / (name + ".log")))
                result.update(native_exit(native_log))
                result["status"] = "PASS"
                print(json.dumps(result), flush=True)
        finally:
            outcome["relayExit"] = stop(process)
            (directory / "result.json").write_text(json.dumps(outcome, indent=2) + "\n")
    if outcome["relayExit"] != 0:
        raise RuntimeError(mode + " Relay shutdown failed: " + str(outcome["relayExit"]))
    return outcome


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--node", default=shutil.which("node") or "node")
    parser.add_argument("--report-dir", type=Path)
    parser.add_argument("--build-dir", type=Path, default=ROOT / "build")
    args = parser.parse_args()
    args.build_dir = args.build_dir.resolve()
    for executable in (args.build_dir / "relay", args.build_dir / "src/transport/native_moq_client"):
        if not executable.is_file():
            parser.error("build the required executable first: " + str(executable))
    report = args.report_dir.resolve() if args.report_dir else Path(tempfile.mkdtemp(prefix="relay-transport-integration-"))
    report.mkdir(parents=True, exist_ok=True)
    # Refuse to overwrite another run's artifacts.
    if any((report / name).exists() for name in ("ws", "wss", "result.json")):
        parser.error("report directory already contains integration results")
    print("Report directory: " + str(report), flush=True)
    results = []
    status = {"status": "FAIL", "modes": results}
    try:
        with tempfile.TemporaryDirectory(prefix="relay-integration-certificate-") as temporary:
            cert, key = Path(temporary) / "cert.pem", Path(temporary) / "key.pem"
            subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                            "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1,DNS:localhost",
                            "-keyout", str(key), "-out", str(cert)], check=True, stdout=subprocess.DEVNULL,
                           stderr=subprocess.PIPE)
            environment = dict(os.environ)
            environment["ASAN_OPTIONS"] = environment.get("ASAN_OPTIONS", "") + ":detect_leaks=1"
            environment["NODE_EXTRA_CA_CERTS"] = str(cert)
            for secure in (False, True):
                results.append(run_mode(args, report, secure, cert, key, environment))
        status["status"] = "PASS"
    except Exception as error:
        status["error"] = str(error)
    (report / "result.json").write_text(json.dumps(status, indent=2) + "\n")
    print(json.dumps(status), flush=True)
    return 0 if status["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
