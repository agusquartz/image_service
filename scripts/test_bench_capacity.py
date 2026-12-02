"""Unit tests for the local capacity benchmark runner."""

import sys
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import bench_capacity  # noqa: E402


class CapacityRunnerTests(unittest.TestCase):
    def test_async_mode_without_exact_count_selects_progressive_workload(self):
        bench_capacity.validate_workload_modes("post", None, None)
        bench_capacity.validate_workload_modes("put", None, None)

    def test_exact_async_wave_requires_async_mode(self):
        with self.assertRaisesRegex(ValueError, "requires --async-mode"):
            bench_capacity.validate_workload_modes(None, 10, None)
        bench_capacity.validate_workload_modes("post", 10, None)

    def test_exact_sync_and_async_workloads_cannot_be_combined(self):
        with self.assertRaisesRegex(ValueError, "cannot be combined"):
            bench_capacity.validate_workload_modes("put", None, 10)
        with self.assertRaisesRegex(ValueError, "cannot be combined"):
            bench_capacity.validate_workload_modes("put", 10, 10)

    def test_parses_progressive_rate_schedule(self):
        self.assertEqual(bench_capacity.parse_positive_ints("10, 50,100", "--rates"), [10, 50, 100])
        with self.assertRaises(ValueError):
            bench_capacity.parse_positive_ints("10,0", "--rates")

    def test_validates_only_http_service_urls(self):
        self.assertEqual(bench_capacity.validate_url("http://localhost:3000/"), "http://localhost:3000")
        for value in ("localhost:3000", "ftp://localhost:3000", "http://"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                bench_capacity.validate_url(value)

    def test_fixture_type_is_inferred_for_webp(self):
        self.assertEqual(
            bench_capacity.fixture_metadata(Path("TEST_IMAGE_ORIGINAL.webp")),
            ("TEST_IMAGE_ORIGINAL.webp", "image/webp"),
        )

    def test_rewrites_loopback_for_docker_load_generator(self):
        self.assertEqual(
            bench_capacity.docker_url("http://127.0.0.1:3000/api"),
            "http://host.docker.internal:3000/api",
        )
        self.assertEqual(
            bench_capacity.docker_url("http://service:3000/api"),
            "http://service:3000/api",
        )

    def test_configuration_snapshot_rejects_secrets(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "config.json"
            path.write_text('{"IMAGE_MAX_INPUT_BYTES": 15728640, "IMAGE_API_KEY": "do-not-store"}')
            with self.assertRaisesRegex(ValueError, "sensitive"):
                bench_capacity.read_config_snapshot(path)

    def test_configuration_snapshot_records_non_secret_values(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "config.json"
            path.write_text('{"IMAGE_MAX_INPUT_BYTES": 15728640, "IMAGE_MAX_CONCURRENCY": 2}')
            self.assertEqual(
                bench_capacity.read_config_snapshot(path),
                {"IMAGE_MAX_INPUT_BYTES": 15728640, "IMAGE_MAX_CONCURRENCY": 2},
            )

    @patch("bench_capacity.platform.system", return_value="Darwin")
    @patch("bench_capacity.shutil.which", side_effect=lambda name: "/usr/sbin/netstat" if name == "netstat" else None)
    @patch("bench_capacity.subprocess.run")
    def test_macos_connection_sample_counts_only_established_listen_port(self, run, _which, _system):
        run.return_value = SimpleNamespace(
            returncode=0,
            stdout=(
                "tcp4 0 0 127.0.0.1.3000 127.0.0.1.54321 ESTABLISHED\n"
                "tcp4 0 0 127.0.0.1.3000 127.0.0.1.54322 TIME_WAIT\n"
                "tcp4 0 0 127.0.0.1.3001 127.0.0.1.54323 ESTABLISHED\n"
            ),
            stderr="",
        )
        result = bench_capacity.sample_host_connections([3000])
        self.assertEqual(result[0]["established_connections"], 1)

    @patch("bench_capacity.shutil.which", return_value="/bin/ps")
    @patch("bench_capacity.subprocess.run")
    def test_process_sample_converts_rss_kib_to_bytes(self, run, _which):
        run.return_value = SimpleNamespace(returncode=0, stdout="12.5 1024\n", stderr="")
        result = bench_capacity.sample_process_stats([123])
        self.assertEqual(result[0]["cpu_percent"], 12.5)
        self.assertEqual(result[0]["rss_bytes"], 1024 * 1024)


if __name__ == "__main__":
    unittest.main()
