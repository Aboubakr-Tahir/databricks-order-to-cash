"""Start a fresh, isolated CDC demo. Never initialize an existing stack."""
import os
import secrets
import subprocess
import time
from pathlib import Path


def compose(*args, stdin=None):
    subprocess.run(["scripts/cdc-test", *args], input=stdin, text=True, check=True)


def main():
    settings = Path(".env.cdc-test")
    if settings.exists():
        raise SystemExit("Existing .env.cdc-test preserved. Use scripts/cdc-test ps to inspect it.")

    # Compose gives shell variables priority over the selected env file.
    template = Path(".env.cdc-test.example").read_text()
    for line in template.splitlines():
        if "=" in line:
            os.environ.pop(line.split("=", 1)[0], None)
    app, capture, init = (secrets.token_hex(24) for _ in range(3))
    config = template.format(id=secrets.token_hex(6), admin=secrets.token_hex(24),
                             app=app, capture=capture)
    with open(settings, "x", opener=lambda path, flags: os.open(path, flags, 0o600)) as file:
        file.write(config)

    compose("build", "receiver")
    compose("up", "-d", "--wait", "postgres")
    psql = ["exec", "-T", "postgres", "sh", "-c",
            'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"']
    compose(*psql, stdin=(
        "\\i /opt/otc-cdc/setup.sql\n"
        f"ALTER ROLE otc_app LOGIN PASSWORD '{app}';\n"
        f"ALTER ROLE otc_capture LOGIN PASSWORD '{capture}';\n"
        f"ALTER ROLE otc_init LOGIN PASSWORD '{init}';\n"
    ))
    compose("run", "--rm", "-T", "--no-deps", "-e", "POSTGRES_USER=otc_init",
            "receiver", "sh", "-ec",
            "read -r POSTGRES_PASSWORD; export POSTGRES_PASSWORD; "
            "exec python -m src.data_generator.historical", stdin=init + "\n")
    compose(*psql, stdin="\\i /opt/otc-cdc/seal.sql\n")
    compose("up", "-d", "--wait", "receiver", "debezium")
    # An active replication slot can precede the final Parquet write.
    print("Waiting for Debezium to reconcile the initial snapshot...", flush=True)
    deadline = time.monotonic() + 180
    while True:
        result = subprocess.run(["scripts/cdc-test", "check"], text=True, capture_output=True)
        if result.returncode == 0:
            print(result.stdout, end="")
            print("CDC ready. All 14 tables match PostgreSQL.")
            return
        if time.monotonic() >= deadline:
            raise SystemExit(result.stderr + "\nSnapshot not verified. Retry scripts/cdc-test check.")
        time.sleep(3)


if __name__ == "__main__":
    main()
