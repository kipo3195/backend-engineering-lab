#!/usr/bin/env python3
"""MS-001 실행, 컨테이너 자원 제한 확인 및 원시 결과 집계. Python 표준 라이브러리만 사용한다."""
import argparse
import csv
import json
from pathlib import Path
import platform
import resource
import shutil
import socket
import statistics
import subprocess
import sys
import time
import urllib.request
import uuid

ROOT = Path(__file__).resolve().parents[2]
DIST = ROOT / "build/ms001-image"
SLOTS = [1, 2, 5, 10, 20, 50]


def command(*args, **kwargs):
    return subprocess.run([str(x) for x in args], check=True, text=True, **kwargs)


def capture(*args):
    return command(*args, stdout=subprocess.PIPE, stderr=subprocess.PIPE).stdout.strip()


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def ready(url, processes=()):
    end = time.monotonic() + 60
    while time.monotonic() < end:
        if any(p.poll() is not None for p in processes):
            raise RuntimeError("서버가 준비 전에 종료됐습니다. server 로그를 확인하세요.")
        try:
            with urllib.request.urlopen(url + "/health", timeout=2) as response:
                if response.read() == b"READY":
                    return
        except OSError:
            pass
        time.sleep(.2)
    raise TimeoutError("server readiness: " + url)


def properties(path):
    return dict(line.split("=", 1) for line in path.read_text().splitlines() if "=" in line)


def aggregate(path, round_number, slots):
    summary = properties(path / "summary.properties")
    if summary.get("transport") != "separate-realtime-v1":
        raise RuntimeError("기존 전송 구조의 결과를 새 측정에 합칠 수 없습니다.")
    with (path / "requests.csv").open() as handle:
        requests = list(csv.DictReader(handle))
    ids = [r["request"] for r in requests]
    if len(ids) != len(set(ids)) or len(ids) != int(summary["requests"]):
        raise RuntimeError("누락 또는 중복된 클라이언트 결과")
    if any(int(r["lease_events"]) != (1 if r["queued"] == "true" else 0) for r in requests):
        raise RuntimeError("HTTP 응답과 lease 알림 횟수가 일치하지 않습니다.")
    units = [int(r["units"]) for r in requests]
    row = {"round": round_number, "slots": slots, "requests": len(ids),
           "makespan_ms": float(summary["makespan_ms"]), "units_total": sum(units),
           "units_mean": statistics.mean(units), "units_min": min(units),
           "units_max": max(units), "queued": sum(r["queued"] == "true" for r in requests)}
    row["units_per_second"] = sum(units) / (row["makespan_ms"] / 1000)
    for i in (1, 2):
        for key in ("cpu_percent", "memory_mean_bytes", "memory_peak_bytes", "max_active", "max_running"):
            row[f"instance{i}_{key}"] = float(summary[f"instance{i}.{key}"])
    for key in ("cpu_percent", "memory_mean_bytes", "memory_peak_bytes", "lease_notifications"):
        row[f"realtime_{key}"] = float(summary[f"realtime.{key}"])
    return row


def write_results(output, rows):
    with (output / "rounds.csv").open("w") as handle:
        writer = csv.DictWriter(handle, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)
    representatives = []
    for slots in sorted({r["slots"] for r in rows}):
        group = [r for r in rows if r["slots"] == slots]
        if len(group) != 3:
            continue
        row = {"slots": slots, "rounds": 3}
        for key in group[0]:
            if key not in ("round", "slots"):
                row[key] = max(r[key] for r in group) if "peak" in key else statistics.mean(r[key] for r in group)
        representatives.append(row)
    if representatives:
        with (output / "representatives.csv").open("w") as handle:
            writer = csv.DictWriter(handle, fieldnames=representatives[0].keys())
            writer.writeheader()
            writer.writerows(representatives)


def client(urls, count, slots, output, work_ms, realtime_url):
    with (output / "client.log").open("w") as log:
        command("java", "-Xss256k", "-cp", str(DIST / "lib/*"), "Measurement001Client",
                *urls, count, slots, output, work_ms, realtime_url, stdout=log, stderr=subprocess.STDOUT, timeout=750)


def smoke(args, output):
    # 로컬 기능 검증은 정식 측정과 결과 폴더를 구분하고 자원 제한 결과로 취급하지 않는다.
    processes, handles = [], []
    namespace = "{ms001-smoke-" + uuid.uuid4().hex + "}"
    uri = args.redis_uri
    if args.redis_server:
        port = free_port()
        uri = f"redis://127.0.0.1:{port}"
        handle = (output / "redis.log").open("w")
        handles.append(handle)
        processes.append(subprocess.Popen([args.redis_server, "--bind", "127.0.0.1", "--port", str(port),
                                          "--save", "", "--appendonly", "no", "--dir", str(output)],
                                         stdout=handle, stderr=subprocess.STDOUT))
        time.sleep(.5)
    try:
        urls = []
        port = free_port()
        realtime_url = f"http://127.0.0.1:{port}"
        handle = (output / "realtime.log").open("w")
        handles.append(handle)
        processes.append(subprocess.Popen(["java", "-Xmx256m", "-Xss256k", "-XX:ActiveProcessorCount=2",
                                           "-cp", str(DIST / "lib/*"), "Measurement001RealtimeServer", uri,
                                           namespace, str(port)], stdout=handle, stderr=subprocess.STDOUT))
        for i in (1, 2):
            port = free_port()
            urls.append(f"http://127.0.0.1:{port}")
            handle = (output / f"server{i}.log").open("w")
            handles.append(handle)
            processes.append(subprocess.Popen(["java", "-Xmx256m", "-Xss256k", "-XX:ActiveProcessorCount=2",
                                               "-cp", str(DIST / "lib/*"), "Measurement001Server", uri,
                                               namespace, str(i), str(args.smoke_slots), str(args.smoke_work_ms), str(port)],
                                              stdout=handle, stderr=subprocess.STDOUT))
        for url in [*urls, realtime_url]:
            ready(url, processes)
        client(urls, args.smoke_count, args.smoke_slots, output, args.smoke_work_ms, realtime_url)
        rows = [aggregate(output, 1, args.smoke_slots)]
        write_results(output, rows)
        return rows
    finally:
        for process in reversed(processes):
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
        for handle in handles:
            handle.close()
        if not args.redis_server:
            print("외부 Redis의 smoke 이름 공간은 남겨 두었습니다: " + namespace)


def docker_measurement(output):
    if not shutil.which("docker"):
        raise RuntimeError("Docker CLI가 없습니다. CPU 2코어·메모리 512 MiB 제한의 정식 측정은 실행하지 않았습니다.")
    capture("docker", "info")
    image = "admission-ms001:local"
    metadata = {"docker_version": capture("docker", "version", "--format", "{{.Server.Version}}")}
    info = json.loads(capture("docker", "info", "--format", "{{json .}}"))
    metadata["environment"] = {key: info.get(key) for key in
                               ("NCPU", "MemTotal", "OSType", "Architecture", "OperatingSystem", "KernelVersion", "CgroupVersion")}
    if info.get("NCPU", 0) < 6:
        raise RuntimeError("작업 서버 2개와 실시간 전송 서버에 총 6 CPU quota를 제공하려면 최소 6 vCPU가 필요합니다.")
    with (output / "image-build.log").open("w") as log:
        command("docker", "build", "-t", image, DIST, stdout=log, stderr=subprocess.STDOUT)
    for name in (image, "redis:7.4-alpine"):
        if name.startswith("redis:"):
            command("docker", "pull", name)
        metadata[name] = json.loads(capture("docker", "image", "inspect", name))
    (output / "images.json").write_text(json.dumps(metadata, indent=2))
    prefix = "ms001-" + uuid.uuid4().hex[:10]
    network, redis_name = prefix + "-network", prefix + "-redis"
    names, rows = [], []
    try:
        command("docker", "network", "create", network, stdout=subprocess.DEVNULL)
        names.append(redis_name)
        command("docker", "run", "-d", "--name", redis_name, "--network", network,
                "redis:7.4-alpine", "redis-server", "--save", "", "--appendonly", "no", stdout=subprocess.DEVNULL)
        for _ in range(60):
            try:
                if capture("docker", "exec", redis_name, "redis-cli", "ping") == "PONG":
                    break
            except subprocess.CalledProcessError:
                pass
            time.sleep(.2)
        else:
            raise TimeoutError("Redis readiness")
        metadata["redis_runtime_version"] = capture("docker", "exec", redis_name, "redis-server", "--version")
        (output / "images.json").write_text(json.dumps(metadata, indent=2))
        # 고정 방향 실행 편향을 줄이되 각 슬롯 조건은 독립 JVM에서 3회 측정한다.
        for round_number, order in enumerate((SLOTS, list(reversed(SLOTS)), SLOTS), 1):
            for slots in order:
                trial = output / f"round-{round_number}-slots-{slots}"
                trial.mkdir()
                namespace = "{ms001-" + uuid.uuid4().hex + "}"
                servers, urls = [], []
                try:
                    realtime_url = None
                    for role in ("1", "2", "realtime"):
                        name = f"{prefix}-r{round_number}-s{slots}-i{role}"
                        servers.append(name)
                        names.append(name)
                        server_args = (["Measurement001RealtimeServer", f"redis://{redis_name}:6379", namespace, 8080]
                                       if role == "realtime" else
                                       ["Measurement001Server", f"redis://{redis_name}:6379", namespace, role, slots, 3000, 8080])
                        command("docker", "run", "-d", "--name", name, "--network", network,
                                "--cpus=2", "--memory=512m", "--memory-swap=512m",
                                "-p", "127.0.0.1::8080", image, *server_args, stdout=subprocess.DEVNULL)
                        port = capture("docker", "port", name, "8080/tcp").rsplit(":", 1)[1]
                        if role == "realtime": realtime_url = "http://127.0.0.1:" + port
                        else: urls.append("http://127.0.0.1:" + port)
                    for url in [*urls, realtime_url]:
                        ready(url)
                    for i, name in enumerate(servers, 1):
                        inspect = json.loads(capture("docker", "inspect", name))[0]
                        host = inspect["HostConfig"]
                        if host["NanoCpus"] != 2_000_000_000 or host["Memory"] != 536_870_912:
                            raise RuntimeError("container resource limit mismatch")
                        (trial / f"container{i}.json").write_text(json.dumps(inspect, indent=2))
                        limits = capture("docker", "exec", name, "sh", "-c",
                                         "cat /sys/fs/cgroup/cpu.max /sys/fs/cgroup/memory.max")
                        quota, period, memory = limits.split()
                        if quota == "max" or int(quota) != 2 * int(period) or int(memory) != 536_870_912:
                            raise RuntimeError("cgroup v2 resource limit mismatch")
                        (trial / f"limits{i}.txt").write_text(limits + "\n")
                        version = command("docker", "exec", name, "java", "-version", stdout=subprocess.PIPE,
                                          stderr=subprocess.STDOUT).stdout
                        (trial / f"java{i}.txt").write_text(version)
                    client(urls, 200, slots, trial, 3000, realtime_url)
                    summary = properties(trial / "summary.properties")
                    if any(summary[f"{name}.resource_source"] != "cgroup-v2" for name in ("instance1", "instance2", "realtime")):
                        raise RuntimeError("cgroup metrics unavailable")
                    rows.append(aggregate(trial, round_number, slots))
                    write_results(output, rows)
                    print(f"PASS round={round_number} slots={slots}", flush=True)
                finally:
                    for name in servers:
                        with (trial / (name + ".log")).open("w") as log:
                            subprocess.run(["docker", "logs", name], stdout=log, stderr=subprocess.STDOUT)
                        subprocess.run(["docker", "rm", "-f", name], stdout=subprocess.DEVNULL)
                        names.remove(name)
                    # 정상 실행과 실패 실행 모두 이번 이름 공간만 정리한다.
                    command("docker", "exec", redis_name, "redis-cli", "EVAL",
                            "local k=redis.call('KEYS',ARGV[1]); for _,v in ipairs(k) do redis.call('DEL',v) end; return #k",
                            0, namespace + ":*", stdout=subprocess.DEVNULL)
        return rows
    finally:
        for name in reversed(names):
            subprocess.run(["docker", "rm", "-f", name], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        subprocess.run(["docker", "network", "rm", network], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--smoke-local", action="store_true")
    parser.add_argument("--redis-uri", default="redis://127.0.0.1:16379")
    parser.add_argument("--redis-server", help="smoke 전용 임시 Redis 실행 파일")
    parser.add_argument("--smoke-count", type=int, default=12)
    parser.add_argument("--smoke-slots", type=int, choices=SLOTS, default=2)
    parser.add_argument("--smoke-work-ms", type=int, default=100)
    args = parser.parse_args()
    if args.smoke_count <= 0 or args.smoke_work_ms <= 0:
        parser.error("smoke count와 work-ms는 양수여야 합니다.")
    # 부하 발생기의 동시 HTTP/WebSocket 연결이 호스트의 낮은 기본 FD 한도에 막히지 않게 한다.
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    resource.setrlimit(resource.RLIMIT_NOFILE, (max(soft, min(8192, hard) if hard != resource.RLIM_INFINITY else 8192), hard))
    mode = "smoke" if args.smoke_local else "measurement"
    output = ROOT / "artifacts/ms001" / (time.strftime("%Y%m%d-%H%M%S") + "-" + mode)
    output.mkdir(parents=True)
    status = {"mode": mode, "host": platform.platform(), "python": sys.version,
              "started_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "status": "RUNNING",
              "transport": "separate-realtime-v1", "worker_instances": 2, "realtime_instances": 1}
    try:
        status["java"] = command("java", "-version", stdout=subprocess.PIPE, stderr=subprocess.STDOUT).stdout.strip()
        if args.smoke_local:
            status["smoke_conditions"] = {"requests": args.smoke_count, "slots": args.smoke_slots,
                                           "work_ms": args.smoke_work_ms, "resource_limits": "NOT ENFORCED"}
        if not (DIST / "lib/measurement.jar").exists():
            raise RuntimeError("먼저 gradle measurementDist를 실행하세요.")
        rows = smoke(args, output) if args.smoke_local else docker_measurement(output)
        status.update(status="PASS", runs=len(rows))
        print("Results: " + str(output))
    except Exception as error:
        status.update(status="FAILED", error=str(error))
        print(str(error), file=sys.stderr)
        return 1
    finally:
        (output / "status.json").write_text(json.dumps(status, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
