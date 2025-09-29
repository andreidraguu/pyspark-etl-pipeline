import pandas as pd
import numpy as np
from pathlib import Path

# creează folderul data dacă nu există
Path("data").mkdir(exist_ok=True)

# simulăm 1 milion de tranzacții
n = 1_000_000
df = pd.DataFrame({
    "day": pd.date_range("2023-01-01", periods=n//1000).repeat(1000),
    "region": np.random.choice(["EU", "US", "APAC"], size=n),
    "customer_id": np.random.randint(1000, 2000, size=n),
    "items": np.random.randint(1, 10, size=n),
    "price": np.random.uniform(10, 200, size=n).round(2)
})

# salvează CSV-ul
df.to_csv("data/sales.csv", index=False)
print("✅ Am generat", len(df), "linii în data/sales.csv")


