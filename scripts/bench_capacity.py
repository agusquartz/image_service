#!/usr/bin/env python3
"""Run a progressive mixed-workload capacity test against one or more instances."""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import mimetypes
import os
import platform
import re
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from typing import Any
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit


ROOT = Path(__file__).resolve().parents[1]
DEFAULT_K6_IMAGE = "grafana/k6:0.54.0"


def parse_csv(value: str, name: str) -> list[str]:
    values = [part.strip() for part in value.split(",") if part.strip()]
    if not values:
        raise ValueError(f"{name} must contain at least one value")
    return values


def parse_positive_ints(value: str, name: str) -> list[int]:
    try:
        values = [int(part.strip()) for part in value.split(",") if part.strip()]
    except ValueError as exc:
        raise ValueError(f"{name} must be a comma-separated list of positive integers") from exc
    if not values or any(number < 1 for number in values):
        raise ValueError(f"{name} must be a comma-separated list of positive integers")
    return values


def validate_workload_modes(async_mode: str | None, exact_async_requests: int | None,
                            exact_requests_per_method: int | None) -> None:
    if exact_async_requests is not None and async_mode is None:
        raise ValueError("--exact-async-requests requires --async-mode")
    if async_mode is not None and exact_requests_per_method is not None:
        raise ValueError("Synchronous exact mode and asynchronous mode cannot be combined")


def validate_url(value: str) -> str:
    parts = urlsplit(value)
    if parts.scheme not in {"http", "https"} or not parts.netloc:
        raise ValueError(f"Invalid service URL: {value}")
    return value.rstrip("/")


def fixture_metadata(path: Path) -> tuple[str, str]:
    content_type, _ = mimetypes.guess_type(path.name)
    if content_type is None or not content_type.startswith("image/"):
        raise ValueError(f"Cannot infer an image content type from fixture name: {path.name}")
    return path.name, content_type


def read_config_snapshot(path: Path | None) -> dict[str, Any]:
    if path is None:
        return {}
    try:
        snapshot = json.loads(path.read_text())
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"Cannot read configuration snapshot {path}: {exc}") from exc
    if not isinstance(snapshot, dict):
        raise ValueError("Configuration snapshot must be a JSON object")
    sensitive = ("secret", "password", "token", "api_key", "apikey", "credential")
    forbidden = [key for key in snapshot if any(part in key.lower() for part in sensitive)]
    if forbidden:
        raise ValueError(f"Configuration snapshot contains sensitive field names: {', '.join(forbidden)}")
    return snapshot


def docker_url(value: str) -> str:
    parts = urlsplit(value)
    if parts.hostname not in {"127.0.0.1", "localhost", "::1"}:
        return value
    netloc = f"host.docker.internal:{parts.port}" if parts.port else "host.docker.internal"
    return urlunsplit((parts.scheme, netloc, parts.path, parts.query, parts.fragment))


def read_host_memory_bytes() -> int | None:
    try:
        pages = os.sysconf("SC_PHYS_PAGES")
        page_size = os.sysconf("SC_PAGE_SIZE")
        return pages * page_size
    except (AttributeError, OSError, ValueError):
        return None


def check_ready(url: str) -> None:
    health_url = f"{url}/health/ready"
    try:
        with urllib.request.urlopen(health_url, timeout=3) as response:
            if response.status != 204:
                raise RuntimeError(f"{health_url} returned HTTP {response.status}")
    except (OSError, urllib.error.URLError) as exc:
        raise RuntimeError(f"Service is not ready at {health_url}: {exc}") from exc


def sample_docker_stats(containers: list[str]) -> list[dict]:
    if not containers or shutil.which("docker") is None:
        return []
    proc = subprocess.run(
        ["docker", "stats", "--no-stream", "--format", "{{json .}}", *containers],
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )
    if proc.returncode != 0:
        return [{"error": proc.stderr.strip(), "ts": dt.datetime.now(dt.timezone.utc).isoformat()}]
    samples = []
    for line in proc.stdout.splitlines():
        try:
            row = json.loads(line)
            samples.append({
                "ts": dt.datetime.now(dt.timezone.utc).isoformat(),
                "container": row.get("Name") or row.get("Container"),
                "cpu_percent": row.get("CPUPerc"),
                "memory": row.get("MemUsage"),
                "memory_percent": row.get("MemPerc"),
                "network_io": row.get("NetIO"),
                "block_io": row.get("BlockIO"),
                "pids": row.get("PIDs"),
            })
        except json.JSONDecodeError:
            continue
    return samples


def sample_process_stats(pids: list[int]) -> list[dict]:
    if not pids:
        return []
    if shutil.which("ps") is None:
        return [{"error": "ps is unavailable; process CPU/RSS were not sampled"}]
    samples = []
    for pid in pids:
        proc = subprocess.run(
            ["ps", "-p", str(pid), "-o", "%cpu=,rss="],
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=False,
        )
        fields = proc.stdout.split()
        sample = {"ts": dt.datetime.now(dt.timezone.utc).isoformat(), "pid": pid}
        if proc.returncode == 0 and len(fields) == 2:
            try:
                sample["cpu_percent"] = float(fields[0])
                sample["rss_bytes"] = int(fields[1]) * 1024
            except ValueError:
                sample["error"] = f"Could not parse ps output: {proc.stdout.strip()}"
        else:
            sample["error"] = proc.stderr.strip() or "Process is not visible to ps"
        samples.append(sample)
    return samples


def sample_host_connections(ports: list[int]) -> list[dict]:
    if not ports:
        return []
    command = None
    if shutil.which("ss") is not None:
        command = ["ss", "-Htan", "state", "established"]
    elif platform.system() == "Darwin" and shutil.which("netstat") is not None:
        command = ["netstat", "-an", "-p", "tcp"]
    if command is None:
        return [{"error": "ss is unavailable; established TCP connections were not sampled"}]
    samples = []
    proc = subprocess.run(
        command,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )
    if proc.returncode != 0:
        return [{"error": proc.stderr.strip()}]
    for port in ports:
        if platform.system() == "Darwin":
            port_suffix = re.compile(rf"(?:\.|:){port}(?:\s|$)")
            count = sum(
                1 for line in proc.stdout.splitlines()
                if line.split()[-1:] == ["ESTABLISHED"]
                and len(line.split()) > 3
                and port_suffix.search(line.split()[3])
            )
        else:
            count = sum(
                1 for line in proc.stdout.splitlines()
                if re.search(rf":{port}\s", line.split()[0])
            )
        samples.append({
            "ts": dt.datetime.now(dt.timezone.utc).isoformat(),
            "port": port,
            "established_connections": count,
        })
    return samples


def sample_readiness(urls: list[str]) -> list[dict]:
    samples = []
    for url in urls:
        health_url = f"{url}/health/ready"
        try:
            with urllib.request.urlopen(health_url, timeout=3) as response:
                status = response.status
        except urllib.error.HTTPError as exc:
            status = exc.code
        except (OSError, urllib.error.URLError) as exc:
            samples.append({
                "ts": dt.datetime.now(dt.timezone.utc).isoformat(),
                "url": health_url,
                "error": str(exc),
            })
            continue
        samples.append({
            "ts": dt.datetime.now(dt.timezone.utc).isoformat(),
            "url": health_url,
            "status": status,
            "ready": status == 204,
        })
    return samples


def run_k6(args: argparse.Namespace, output: Path, urls: list[str], monitor_urls: list[str]) -> int:
    secret_directory = tempfile.TemporaryDirectory(prefix="file-infrastructure-k6-")
    secret_path = Path(secret_directory.name) / "api-key"
    secret_path.write_text(args.api_key)
    secret_path.chmod(0o600)
    env = {
        "BASE_URLS": ",".join(urls),
        "FIXTURE_PATH": str(args.fixture.resolve()),
        "FIXTURE_FILENAME": args.fixture_name,
        "FIXTURE_CONTENT_TYPE": args.fixture_content_type,
        "API_KEY_FILE": str(secret_path),
        "RATES": ",".join(map(str, args.rates)),
        "RAMP_SECONDS": str(args.ramp_seconds),
        "HOLD_SECONDS": str(args.hold_seconds),
        "PREALLOCATED_VUS": str(args.preallocated_vus),
        "MAX_VUS": str(args.max_vus),
        "EXACT_REQUESTS_PER_METHOD": str(args.exact_requests_per_method or 0),
        "PHASE_GAP_SECONDS": str(args.phase_gap_seconds),
        "ASYNC_MODE": args.async_mode or "",
        "EXACT_ASYNC_REQUESTS": str(args.exact_async_requests or 0),
        "KEEP_DATA": str(args.keep_data).lower(),
        "RUN_ID": output.name,
        "WEIGHT_POST": str(args.weight_post),
        "WEIGHT_PUT": str(args.weight_put),
        "WEIGHT_GET": str(args.weight_get),
        "WEIGHT_RANGE": str(args.weight_range),
        "SUMMARY_PATH": str(output / "k6-summary.json"),
    }
    if shutil.which("k6"):
        version = subprocess.run(["k6", "version"], text=True, capture_output=True, check=False)
        command = ["k6", "run"]
        command.extend(f"--env={key}={value}" for key, value in env.items())
        command.append(str(ROOT / "bench" / "capacity.js"))
        output_metadata = {"generator": "native-k6", "version": version.stdout.strip()}
    else:
        command = [
            "docker", "run", "--rm", "--add-host", "host.docker.internal:host-gateway",
            "--volume", f"{ROOT}:/workspace:ro",
            "--volume", f"{args.fixture.resolve()}:/fixture.png:ro",
            "--volume", f"{secret_path}:/run/secrets/image_api_key:ro",
            "--volume", f"{output}:/results",
        ]
        for key, value in env.items():
            if key == "FIXTURE_PATH":
                value = "/fixture.png"
            elif key == "API_KEY_FILE":
                value = "/run/secrets/image_api_key"
            elif key == "SUMMARY_PATH":
                value = "/results/k6-summary.json"
            command.extend(["--env", f"{key}={value}"])
        command.extend([args.k6_image, "run", "/workspace/bench/capacity.js"])
        output_metadata = {"generator": "docker-k6", "image": args.k6_image}

    try:
        with (output / "generator.log").open("w") as log:
            process = subprocess.Popen(command, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
            samples: list[dict] = []
            process_samples: list[dict] = []
            connection_samples: list[dict] = []
            while process.poll() is None:
                samples.extend(sample_docker_stats(args.containers))
                process_samples.extend(sample_process_stats(args.process_pids))
                connection_samples.extend(sample_host_connections(args.listen_ports))
                time.sleep(args.resource_sample_seconds)
            samples.extend(sample_docker_stats(args.containers))
            process_samples.extend(sample_process_stats(args.process_pids))
            connection_samples.extend(sample_host_connections(args.listen_ports))
            recovery_samples: list[dict] = []
            recovery_deadline = time.monotonic() + args.recovery_seconds
            while time.monotonic() < recovery_deadline:
                samples.extend(sample_docker_stats(args.containers))
                process_samples.extend(sample_process_stats(args.process_pids))
                connection_samples.extend(sample_host_connections(args.listen_ports))
                recovery_samples.extend(sample_readiness(monitor_urls))
                time.sleep(min(args.resource_sample_seconds, max(0, recovery_deadline - time.monotonic())))
            (output / "container-stats.json").write_text(json.dumps(samples, indent=2) + "\n")
            (output / "process-stats.json").write_text(json.dumps(process_samples, indent=2) + "\n")
            (output / "host-connections.json").write_text(json.dumps(connection_samples, indent=2) + "\n")
            (output / "recovery-health.json").write_text(json.dumps(recovery_samples, indent=2) + "\n")
            output_metadata["exit_code"] = process.returncode
    except OSError as exc:
        raise RuntimeError(f"Could not start load generator: {exc}") from exc
    finally:
        secret_directory.cleanup()
    (output / "generator.json").write_text(json.dumps(output_metadata, indent=2) + "\n")
    return int(process.returncode or 0)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-urls", required=True,
                        help="comma-separated published service URLs; requests are distributed evenly by VU")
    parser.add_argument("--fixture", type=Path, default=ROOT / "TEST_IMAGE_ORIGINAL.png")
    parser.add_argument("--rates", default="10,50,100,250,500",
                        help="iteration rates per second, measured with a ramp and then a steady hold")
    parser.add_argument("--ramp-seconds", type=int, default=30)
    parser.add_argument("--hold-seconds", type=int, default=60)
    parser.add_argument("--preallocated-vus", type=int, default=32)
    parser.add_argument("--max-vus", type=int, default=512)
    parser.add_argument("--exact-requests-per-method", type=int,
                        help="seed this many resources, then run separate concurrent PUT, POST, full GET, and Range GET waves")
    parser.add_argument("--async-mode", choices=("post", "put"),
                        help="run async jobs progressively at --rates, or as one wave with --exact-async-requests; PUT seeds replacement targets")
    parser.add_argument("--exact-async-requests", type=int,
                        help="run one async submission wave with this many virtual users; requires --async-mode")
    parser.add_argument("--phase-gap-seconds", type=int, default=30,
                        help="seconds between exact-mode waves; must be at least 10 so phases do not overlap")
    parser.add_argument("--keep-data", action="store_true",
                        help="keep exact-mode test resources instead of deleting the generated namespace resources")
    parser.add_argument("--weight-post", type=int, default=10)
    parser.add_argument("--weight-put", type=int, default=10)
    parser.add_argument("--weight-get", type=int, default=60)
    parser.add_argument("--weight-range", type=int, default=20)
    parser.add_argument("--config-label", default="defaults",
                        help="human-readable effective configuration label; never include secrets")
    parser.add_argument("--config-snapshot", type=Path,
                        help="optional JSON object of effective non-secret service limits recorded with the run")
    parser.add_argument("--containers", default="",
                        help="optional Docker container names/IDs to sample during the run")
    parser.add_argument("--process-pids", default="",
                        help="optional host process IDs to sample CPU/RSS with ps")
    parser.add_argument("--listen-ports", default="",
                        help="optional host-published ports; samples established sockets with Linux ss")
    parser.add_argument("--resource-sample-seconds", type=float, default=1.0)
    parser.add_argument("--recovery-seconds", type=int, default=30,
                        help="continue sampling resources and readiness after the load stops; use 0 to disable")
    parser.add_argument("--k6-image", default=DEFAULT_K6_IMAGE)
    parser.add_argument("--output-root", type=Path, default=ROOT / "bench" / "results" / "capacity")
    args = parser.parse_args()

    try:
        urls = [validate_url(url) for url in parse_csv(args.base_urls, "--base-urls")]
        args.rates = parse_positive_ints(args.rates, "--rates")
        args.containers = [item for item in args.containers.split(",") if item.strip()]
        args.process_pids = parse_positive_ints(args.process_pids, "--process-pids") if args.process_pids else []
        args.listen_ports = parse_positive_ints(args.listen_ports, "--listen-ports") if args.listen_ports else []
        if any(port > 65535 for port in args.listen_ports):
            raise ValueError("--listen-ports values must be between 1 and 65535")
        if not args.fixture.is_file():
            raise ValueError(f"Fixture not found: {args.fixture}")
        args.fixture_name, args.fixture_content_type = fixture_metadata(args.fixture)
        args.api_key = os.environ.get("IMAGE_API_KEY", "")
        if not args.api_key:
            raise ValueError("Set IMAGE_API_KEY in the environment for the private-by-default API")
        if min(args.ramp_seconds, args.hold_seconds, args.preallocated_vus,
               args.resource_sample_seconds) <= 0 or args.max_vus < args.preallocated_vus:
            raise ValueError("Ramp, hold, sampling, and VU settings must be positive and max VUs must cover preallocated VUs")
        if args.exact_requests_per_method is not None and args.exact_requests_per_method < 1:
            raise ValueError("--exact-requests-per-method must be positive")
        if args.exact_async_requests is not None and args.exact_async_requests < 1:
            raise ValueError("--exact-async-requests must be positive")
        validate_workload_modes(args.async_mode, args.exact_async_requests,
                                args.exact_requests_per_method)
        if args.phase_gap_seconds < 10:
            raise ValueError("--phase-gap-seconds must be at least 10")
        if args.recovery_seconds < 0:
            raise ValueError("Recovery duration cannot be negative")
        weights = [args.weight_post, args.weight_put, args.weight_get, args.weight_range]
        if any(weight < 0 for weight in weights) or sum(weights) != 100:
            raise ValueError("Workload weights must be non-negative and sum to 100")
        if not shutil.which("k6") and not shutil.which("docker"):
            raise ValueError("Install k6 or Docker to run the load generator")
        if args.containers and not shutil.which("docker"):
            raise ValueError("--containers requires the Docker CLI")
        for url in urls:
            check_ready(url)
        config_snapshot = read_config_snapshot(args.config_snapshot)
    except (ValueError, RuntimeError) as exc:
        parser.error(str(exc))

    timestamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    run_dir = args.output_root.resolve() / f"{timestamp}-{len(urls)}-instances"
    run_dir.mkdir(parents=True, exist_ok=False)
    if args.exact_requests_per_method is not None or args.exact_async_requests is not None:
        exact_requests = args.exact_requests_per_method or args.exact_async_requests
        approximate_iterations = exact_requests
        requests_per_iteration = 4 if args.exact_requests_per_method is not None else 1
        setup_seed_requests = (args.exact_requests_per_method
                               if args.exact_requests_per_method is not None
                               else args.exact_async_requests if args.async_mode == "put" else 0)
        cleanup_requests = (
            0 if args.keep_data else 2 * args.exact_requests_per_method
        ) if args.exact_requests_per_method is not None else 0
    else:
        approximate_iterations = sum(rate * args.hold_seconds for rate in args.rates)
        approximate_iterations += sum(
            ((args.rates[index - 1] if index else args.rates[0]) + rate) * args.ramp_seconds // 2
            for index, rate in enumerate(args.rates)
        )
        requests_per_iteration = 1
        setup_seed_requests = args.max_vus if args.async_mode == "put" else 0
        cleanup_requests = 0
    metadata = {
        "started_at": dt.datetime.now(dt.timezone.utc).isoformat(),
        "git_sha": subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT,
                                  text=True, capture_output=True, check=False).stdout.strip(),
        "host": platform.platform(),
        "host_architecture": platform.machine(),
        "host_logical_cpus": os.cpu_count(),
        "host_memory_bytes": read_host_memory_bytes(),
        "service_urls": urls,
        "instance_count": len(urls),
        "config_label": args.config_label,
        "effective_config_snapshot": config_snapshot,
        "fixture_bytes": args.fixture.stat().st_size,
        "fixture_sha256": hashlib.sha256(args.fixture.read_bytes()).hexdigest(),
        "rates_iterations_per_second": args.rates,
        "ramp_seconds_per_level": args.ramp_seconds,
        "hold_seconds_per_level": args.hold_seconds,
        "recovery_seconds": args.recovery_seconds,
        "approximate_total_iterations": approximate_iterations,
        "setup_seed_requests": setup_seed_requests,
        "setup_seed_concurrency": min(setup_seed_requests, 4),
        "cleanup_requests": cleanup_requests,
        "approximate_total_http_requests": approximate_iterations * requests_per_iteration + setup_seed_requests + cleanup_requests,
        "http_request_count_is_minimum": args.async_mode is not None,
        "workload_percent": {
            "post_create": args.weight_post,
            "put_replace": args.weight_put,
            "get_full": args.weight_get,
            "get_range": args.weight_range,
        },
        "preallocated_vus": args.preallocated_vus,
        "max_vus": args.max_vus,
        "exact_concurrent_vus": args.exact_requests_per_method or args.exact_async_requests,
        "requests_per_operation": args.exact_requests_per_method or args.exact_async_requests,
        "exact_phase_order": ["seed_post", "put_replace", "post_extra", "get_full", "get_range"]
        if args.exact_requests_per_method else None,
        "exact_phase_gap_seconds": args.phase_gap_seconds if args.exact_requests_per_method else None,
        "async_mode": args.async_mode,
        "exact_async_requests": args.exact_async_requests,
        "async_phase_order": (["seed_post", "async_put_submit_and_poll"] if args.async_mode == "put"
                              else ["async_post_submit_and_poll"] if args.async_mode == "post" else None),
        "async_load_mode": ("exact_wave" if args.exact_async_requests is not None
                            else "progressive_arrival_rate" if args.async_mode is not None else None),
        "async_iteration_semantics": (
            "Each iteration submits one async job and polls until terminal before the VU starts another iteration."
            if args.async_mode is not None else None
        ),
        "container_names_sampled": args.containers,
        "process_pids_sampled": args.process_pids,
        "host_listen_ports_sampled": args.listen_ports,
        "warning": "Arrival rate is iterations/s, not simultaneous users or HTTP request rate. See bench/README.md.",
    }
    (run_dir / "metadata.json").write_text(json.dumps(metadata, indent=2) + "\n")
    service_urls = urls if shutil.which("k6") else [docker_url(url) for url in urls]
    try:
        result = run_k6(args, run_dir, service_urls, urls)
    except RuntimeError as exc:
        metadata["runner_error"] = str(exc)
        result = 2
    metadata["ended_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
    metadata["exit_code"] = result
    summary_path = run_dir / "k6-summary.json"
    if summary_path.is_file():
        try:
            metadata["k6_summary"] = json.loads(summary_path.read_text())
        except json.JSONDecodeError:
            metadata["summary_parse_error"] = "k6 output was not valid JSON"
    (run_dir / "result.json").write_text(json.dumps(metadata, indent=2) + "\n")
    print(f"Results: {run_dir}")
    if result != 0:
        print(f"Load generator exited with status {result}; inspect generator.log", file=sys.stderr)
    return result


if __name__ == "__main__":
    raise SystemExit(main())
