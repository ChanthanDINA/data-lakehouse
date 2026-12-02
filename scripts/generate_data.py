import csv, json, random
from pathlib import Path
from datetime import date, timedelta

random.seed(2026)
ROOT = Path("/workspace/data/generated")
ROOT.mkdir(parents=True, exist_ok=True)

cities = ["Phnom Penh", "Siem Reap", "Battambang", "Kampong Cham", "Sihanoukville"]
statuses = ["SUCCESS", "SUCCESS", "SUCCESS", "FAILED", "PENDING"]
currencies = ["USD", "KHR"]

customers = []
for i in range(1, 81):
    customers.append({
        "customer_id": f"C{i:04d}",
        "customer_name": f"Customer {i:03d}",
        "city": random.choice(cities),
        "registration_date": (date(2024, 1, 1) + timedelta(days=random.randint(0, 900))).isoformat()
    })

with open(ROOT / "customers.json", "w", encoding="utf-8") as f:
    for row in customers:
        f.write(json.dumps(row) + "\n")

products = [
    ["P01", "Savings Transfer", "TRANSFER"],
    ["P02", "Bill Payment", "PAYMENT"],
    ["P03", "Merchant Payment", "PAYMENT"],
    ["P04", "Cash Withdrawal", "CASH"],
]
with open(ROOT / "products.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["product_id", "product_name", "product_category"])
    w.writerows(products)

with open(ROOT / "transactions.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["transaction_id", "customer_id", "product_id", "amount", "currency", "transaction_date", "status"])
    rows = []
    for i in range(1, 1201):
        d = date(2026, 10, 1) + timedelta(days=random.randint(0, 30))
        amount = round(random.uniform(2, 800), 2)
        row = [f"T{i:06d}", f"C{random.randint(1,80):04d}", random.choice(["P01","P02","P03","P04"]),
               amount, random.choice(currencies), d.isoformat(), random.choice(statuses)]
        rows.append(row)
        w.writerow(row)
    # Deliberately add 5 duplicate rows for data-quality practice
    for row in rows[:5]:
        w.writerow(row)

print(f"Generated synthetic data under {ROOT}")
