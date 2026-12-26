"""Generate 12 months of labelled transactions + reference files. Standard library only.

    python3 generator/generate_history.py --rows 50000          # development
    python3 generator/generate_history.py --rows 2000000        # demo volume
"""
import argparse
import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

COUNTRIES = ["MA", "FR", "ES", "DE", "IT", "GB", "US", "AE"]
WEIGHTS = [40, 20, 8, 8, 6, 6, 8, 4]
HIGH_RISK = ["IR", "KP", "MM"]    # FATF "call for action" list, 30 October 2026
CURRENCIES = ["EUR", "MAD", "USD", "GBP"]
CHANNELS = ["virement", "carte", "especes", "en_ligne"]
HEADER = ["id_transaction", "date_transaction", "id_compte_source", "id_compte_dest", "montant",
          "devise", "pays_source", "pays_dest", "canal", "statut", "suspect"]


def account(i):
    return f"AC{i:07d}"


def normal_tx(rng, ts, src, n_accounts):
    dst = src
    while dst == src:
        dst = account(rng.randrange(n_accounts))
    amount = round(min(rng.lognormvariate(5.5, 1.2), 60000), 2)
    country = rng.choices(COUNTRIES, WEIGHTS)[0]
    # legitimate look-alikes, so the model cannot cheat with a single rule
    r = rng.random()
    if r < 0.02:
        amount = float(rng.choice([1000, 2000, 5000, 10000]))
    elif r < 0.025:
        amount = round(rng.uniform(9000, 9999), 2)
    if rng.random() < 0.005:
        country = rng.choice(HIGH_RISK)
    return [ts, src, dst, amount, rng.choices(CURRENCIES, [60, 25, 10, 5])[0], "MA", country,
            rng.choice(CHANNELS), "validee", 0]


def pattern(rng, ts, src, n_accounts, kind=None):
    """Return a list of suspicious transactions for one laundering pattern."""
    kind = kind or rng.choice(["structuring", "velocity", "high_risk", "round", "round_trip"])
    base = normal_tx(rng, ts, src, n_accounts)
    rows = []

    def add(minutes, **changes):
        row = list(base)
        row[0] = ts + timedelta(minutes=minutes)
        row[9] = 1
        positions = {"src": 1, "dst": 2, "amount": 3, "currency": 4, "country": 6, "channel": 7}
        for key, value in changes.items():
            row[positions[key]] = value
        rows.append(row)

    if kind == "structuring":
        for i in range(rng.randint(2, 4)):
            add(i * rng.randint(30, 600), amount=round(rng.uniform(9400, 9990), 2), currency="EUR", channel="especes")
    elif kind == "velocity":
        for i in range(10):
            add(i, amount=round(rng.uniform(300, 2500), 2), dst=account(rng.randrange(n_accounts)),
                country=rng.choice(COUNTRIES), channel="virement")
    elif kind == "high_risk":
        add(0, amount=round(rng.uniform(3000, 40000), 2), country=rng.choice(HIGH_RISK), channel="virement")
    elif kind == "round":
        for i in range(rng.randint(1, 3)):
            add(i * 120, amount=float(rng.choice([5000, 10000, 20000, 50000])), channel="virement")
    else:  # round_trip: money leaves, then the same amount comes back
        amount = round(rng.uniform(5000, 30000), 2)
        add(0, amount=amount, channel="virement")
        add(rng.randint(60, 2880), amount=amount, src=base[2], dst=src, channel="virement")
    return rows


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--rows", type=int, default=50000)
    p.add_argument("--end-date", default="2026-11-30", help="last day of the 12-month history")
    p.add_argument("--out", default="data")
    args = p.parse_args()

    rng = random.Random(42)
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    end = datetime.fromisoformat(args.end_date)
    start = end - timedelta(days=365)
    n_accounts = max(500, args.rows // 100)      # about 100 transactions per account per year
    n_clients = int(n_accounts * 0.8)

    with open(out / "clients.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["id_client", "nom_fictif", "pays_residence"])
        for i in range(n_clients):
            w.writerow([f"CL{i:07d}", f"Client {i}", rng.choices(COUNTRIES, WEIGHTS)[0]])

    with open(out / "comptes.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["id_compte", "id_client", "date_ouverture"])
        for i in range(n_accounts):
            opened = end - timedelta(days=rng.randint(30, 3650))
            w.writerow([account(i), f"CL{rng.randrange(n_clients):07d}", opened.date()])

    def random_ts():
        return start + timedelta(seconds=rng.randrange(365 * 86400))

    rows = []
    target_suspect = int(args.rows * 0.02)
    n_suspect = 0
    while n_suspect < target_suspect:
        group = pattern(rng, random_ts(), account(rng.randrange(n_accounts)), n_accounts)
        rows += group
        n_suspect += len(group)
    while len(rows) < args.rows:
        rows.append(normal_tx(rng, random_ts(), account(rng.randrange(n_accounts)), n_accounts))
    rows.sort(key=lambda r: r[0])

    with open(out / "historique_transactions.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(HEADER)
        for i, row in enumerate(rows, start=1):
            ts, label = row[0], row[9]
            if rng.random() < 0.01:              # 1 % label noise: real labels are imperfect
                label = 0
            amount = row[3]
            if rng.random() < 0.001:             # a few bad rows so quality checks have work to do
                amount = -amount
            w.writerow([i, ts.strftime("%Y-%m-%d %H:%M:%S"), row[1], row[2], amount, *row[4:9], label])

    print(f"{len(rows)} transactions, {n_suspect} from suspicious patterns, "
          f"{n_accounts} accounts -> {out}/")


if __name__ == "__main__":
    main()
