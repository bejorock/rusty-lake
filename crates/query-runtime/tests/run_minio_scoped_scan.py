"""Run scoped Lance catalog, read and append tests against fresh loopback MinIO."""

import argparse
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request


REPO = Path(__file__).resolve().parents[3]


def reserve_ports():
    with socket.socket() as api, socket.socket() as console:
        api.bind(("127.0.0.1", 0))
        console.bind(("127.0.0.1", 0))
        return api.getsockname()[1], console.getsockname()[1]


def wait_for_minio(server, endpoint):
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    deadline = time.monotonic() + 20
    while server.poll() is None and time.monotonic() < deadline:
        try:
            with opener.open(f"{endpoint}/minio/health/ready", timeout=1) as response:
                if response.status == 200:
                    return
        except (OSError, urllib.error.URLError):
            time.sleep(0.1)
    raise RuntimeError("Disposable MinIO did not start")


def provision(mc, root, env, endpoint, admin, password):
    mc_env = {**env, "MC_HOST_fixture": f"http://{admin}:{password}@{endpoint.split('://')[1]}"}

    def run_mc(*args):
        result = subprocess.run(
            [mc, "--config-dir", root / "mc", *args], cwd=root, env=mc_env,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=20,
        )
        if result.returncode:
            # `mc admin user add` may include a generated key in its output or args.
            raise RuntimeError(f"MinIO provisioning failed at {args[0]} {args[1]}")

    test_env = {"RUSTY_LAKE_TEST_MINIO_ENDPOINT": endpoint}
    for bucket in ("scope-scan-a", "scope-scan-b"):
        run_mc("mb", f"fixture/{bucket}")
    for suffix, bucket, writable in (
        ("A", "scope-scan-a", True), ("B", "scope-scan-b", True),
        ("READ_A", "scope-scan-a", False),
    ):
        policy_name = f"scope-{suffix.lower()}"
        user = f"{policy_name}-{secrets.token_hex(8)}"
        secret = secrets.token_hex(24)
        policy = root / f"{policy_name}.json"
        arn = f"arn:aws:s3:::{bucket}"
        actions = ["s3:GetObject"]
        if writable:
            actions += ["s3:PutObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"]
        statements = [
            {"Effect": "Allow", "Action": ["s3:ListBucket", "s3:GetBucketLocation"], "Resource": arn},
            {"Effect": "Allow", "Action": actions, "Resource": arn + "/*"},
        ]
        if writable:
            # Lance deletes a staging marker during catalog table creation.
            statements.append({"Effect": "Allow", "Action": "s3:DeleteObject",
                               "Resource": arn + "/catalog/*"})
        policy.write_text(json.dumps({"Version": "2012-10-17", "Statement": statements}))
        run_mc("admin", "user", "add", "fixture", user, secret)
        run_mc("admin", "policy", "create", "fixture", policy_name, policy)
        run_mc("admin", "policy", "attach", "fixture", policy_name, "--user", user)
        test_env[f"RUSTY_LAKE_TEST_MINIO_ACCESS_KEY_{suffix}"] = user
        test_env[f"RUSTY_LAKE_TEST_MINIO_SECRET_KEY_{suffix}"] = secret
    return test_env


def build_tests(offline):
    cargo_env = {name: os.environ[name] for name in (
        "HOME", "PATH", "CARGO_HOME", "CARGO_TARGET_DIR", "CARGO_BUILD_JOBS", "CARGO_INCREMENTAL",
        "RUSTUP_HOME", "RUSTUP_TOOLCHAIN",
    ) if name in os.environ}
    command = ["cargo", "test", "--workspace", "--locked", "--no-run",
               "--message-format=json-render-diagnostics"]
    if offline:
        command.append("--offline")
    output = subprocess.run(command, cwd=REPO, env=cargo_env, check=True, timeout=600, text=True,
                            stdout=subprocess.PIPE).stdout
    expected = {("scoped_lance_scan", "test"), ("lance", "lib")}
    paths = {}
    for line in output.splitlines():
        item = json.loads(line)
        if item.get("reason") != "compiler-artifact" or not item.get("executable"):
            continue
        target = item["target"]
        key = (target["name"], target["kind"][0])
        if key in expected:
            if key in paths:
                raise RuntimeError(f"Duplicate {key[0]} test binary")
            paths[key] = item["executable"]
    if paths.keys() != expected:
        raise RuntimeError("Unable to locate the disposable MinIO test binaries")
    return paths[("scoped_lance_scan", "test")], paths[("lance", "lib")]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--minio", type=Path, required=True, help="path to the MinIO binary")
    parser.add_argument("--mc", type=Path, required=True, help="path to the MinIO client binary")
    parser.add_argument("--offline", action="store_true", help="run Cargo offline")
    args = parser.parse_args()
    minio, mc = args.minio.resolve(strict=True), args.mc.resolve(strict=True)
    scan, recovery = build_tests(args.offline)
    with tempfile.TemporaryDirectory(prefix="rusty-lake-minio-") as directory:
        root = Path(directory)
        (root / "data").mkdir()
        (root / ".env").touch()
        env = {"HOME": directory, "PATH": os.environ["PATH"], "LANG": "C"}
        api, console = reserve_ports()
        endpoint = f"http://127.0.0.1:{api}"
        admin, password = "fixture-" + secrets.token_hex(8), secrets.token_hex(24)
        with (root / "minio.log").open("wb") as log:
            server = subprocess.Popen(
                [minio, "server", "--address", f"127.0.0.1:{api}",
                 "--console-address", f"127.0.0.1:{console}", root / "data"],
                cwd=root, env={**env, "MINIO_ROOT_USER": admin, "MINIO_ROOT_PASSWORD": password,
                               "MINIO_BROWSER": "off", "MINIO_UPDATE": "off"},
                stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
            )
        try:
            wait_for_minio(server, endpoint)
            test_env = provision(mc, root, env, endpoint, admin, password)
            # The explicit-key test must not fall back to a working ambient key.
            test_env["AWS_ACCESS_KEY_ID"] = test_env["RUSTY_LAKE_TEST_MINIO_ACCESS_KEY_A"]
            test_env["AWS_SECRET_ACCESS_KEY"] = test_env["RUSTY_LAKE_TEST_MINIO_SECRET_KEY_A"]
            subprocess.run([scan, "--ignored", "--exact", "shared_worker_enforces_minio_bucket_credentials"],
                           cwd=root, env={**env, **test_env}, check=True, timeout=60)
            # Force even the stock storage path to use the disposable server and key A.
            ambient = {"S3_ENDPOINT": endpoint, "S3_REGION": "us-east-1", "S3_ALLOW_HTTP": "true",
                       "S3_ACCESS_KEY_ID": test_env["AWS_ACCESS_KEY_ID"],
                       "S3_SECRET_ACCESS_KEY": test_env["AWS_SECRET_ACCESS_KEY"]}
            subprocess.run([recovery, "--ignored", "--exact",
                            "catalog::scoped_snapshot::tests::scoped_publication_and_append_recovery_use_the_catalog_key"],
                           cwd=root, env={**env, **test_env, **ambient}, check=True, timeout=60)
        finally:
            if server.poll() is None:
                server.terminate()
                try:
                    server.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    server.kill()
                    server.wait(timeout=5)


if __name__ == "__main__":
    main()
