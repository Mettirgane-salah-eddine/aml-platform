"""Simulate the live bank: INSERT into MySQL every few seconds (Debezium picks it up).

    docker compose --profile live up -d producer
    # force a pattern during the demo:
    docker compose --profile live run --rm producer --scenario structuring
"""
import argparse
import csv
import os
import random
import time
from datetime import datetime, timezone

import pymysql

from generate_history import normal_tx, pattern

SQL = """INSERT INTO transactions (date_transaction, id_compte_source, id_compte_dest, montant,
         devise, pays_source, pays_dest, canal, statut) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)"""


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--interval", type=float, default=5.0)
    p.add_argument("--scenario", choices=["structuring", "velocity", "high_risk", "round", "round_trip"],
                   help="insert one suspicious group, then exit")
    args = p.parse_args()

    with open("/data/raw/comptes.csv") as f:
        n_accounts = sum(1 for _ in csv.reader(f)) - 1
    rng = random.Random()
    conn = pymysql.connect(host="mysql", user="app", password=os.environ["APP_PASSWORD"],
                           database="banque", autocommit=True)

    def insert(row):
        row = list(row[:9])
        row[0] = datetime.now(timezone.utc).replace(tzinfo=None)   # stored as UTC
        with conn.cursor() as cur:
            cur.execute(SQL, row)
        print("inserted", row[1], row[3], row[4], row[6], flush=True)

    def new(kind=None):
        src = f"AC{rng.randrange(n_accounts):07d}"
        now = datetime.now()
        return pattern(rng, now, src, n_accounts, kind) if kind else [normal_tx(rng, now, src, n_accounts)]

    if args.scenario:
        for row in new(args.scenario):
            insert(row)
            time.sleep(1)
        return
    while True:
        kind = rng.choice(["structuring", "high_risk", "round_trip", "velocity"]) if rng.random() < 0.05 else None
        for row in new(kind):
            insert(row)
            time.sleep(args.interval)


if __name__ == "__main__":
    main()
