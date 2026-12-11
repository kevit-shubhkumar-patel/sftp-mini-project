"""producer.py - pretends to be the partner ("Acme").

Creates a daily orders CSV plus a SHA-256 checksum file, then uploads both
to the SFTP server using the atomic upload pattern:
    upload as  <name>.part   ->   rename to  <name>
"""
import argparse
import csv
import datetime as dt
import hashlib
import random
from pathlib import Path

import paramiko

HOST = "localhost"
PORT = 2222
USER = "partner"
KEY_FILE = "keys/producer_key"     # the producer's own private key
KNOWN_HOSTS = "keys/known_hosts"   # the server host key we trust (topic 5)
REMOTE_INBOUND = "/upload/inbound"


def make_orders_csv(path: Path, day: dt.date, rows: int, corrupt: bool) -> None:
    with path.open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["order_id", "order_date", "customer_id", "amount"])
        for i in range(1, rows + 1):
            amount = f"{random.uniform(5, 500):.2f}"
            if corrupt and i == rows // 2:
                amount = "not-a-number"
            writer.writerow([f"{day:%Y%m%d}-{i:04d}", day.isoformat(),
                             f"C{random.randint(1, 999):03d}", amount])


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def connect() -> paramiko.SSHClient:
    client = paramiko.SSHClient()
    client.load_host_keys(KNOWN_HOSTS)                           # trust only this host key
    client.set_missing_host_key_policy(paramiko.RejectPolicy())  # unknown host -> refuse
    client.connect(HOST, port=PORT, username=USER, key_filename=KEY_FILE,
                   look_for_keys=False, allow_agent=False, timeout=10)
    return client


def atomic_put(sftp: paramiko.SFTPClient, local: Path, remote_final: str) -> None:
    remote_tmp = remote_final + ".part"
    sftp.put(str(local), remote_tmp, confirm=True)  # confirm=True: checks remote size == local size
    sftp.posix_rename(remote_tmp, remote_final)     # atomic; overwrites an old copy if present
    print(f"uploaded {remote_final}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", type=dt.date.fromisoformat, default=dt.date.today())
    parser.add_argument("--rows", type=int, default=50)
    parser.add_argument("--corrupt", action="store_true")
    args = parser.parse_args()

    out_dir = Path("outbox")
    out_dir.mkdir(exist_ok=True)
    name = f"orders_{args.date.isoformat()}.csv"
    data_file = out_dir / name
    make_orders_csv(data_file, args.date, args.rows, args.corrupt)

    checksum_file = out_dir / f"{name}.sha256"
    checksum_file.write_text(f"{sha256_of(data_file)}  {name}\n")  # same format as `sha256sum`

    client = connect()
    try:
        sftp = client.open_sftp()
        # Order matters: the checksum goes up first, so it is already there
        # at the moment the .csv "appears" for the consumer.
        atomic_put(sftp, checksum_file, f"{REMOTE_INBOUND}/{checksum_file.name}")
        atomic_put(sftp, data_file, f"{REMOTE_INBOUND}/{name}")
    finally:
        client.close()


if __name__ == "__main__":
    main()