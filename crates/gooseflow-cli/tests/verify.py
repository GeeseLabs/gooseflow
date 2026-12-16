# Copyright 2026 GooseFlow Developers
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Native independent oracle. Compare bags including every bit of DOUBLE."""
from collections import Counter
import json
from pathlib import Path
import struct
import sys

import duckdb


def bag(rows):
    return Counter(
        tuple(struct.pack(">d", v) if isinstance(v, float) else v for v in row)
        for row in rows
    )


if duckdb.__version__ != "2.0.1":
    raise RuntimeError(f"Expected DuckDB 2.0.1, got {duckdb.__version__}")

root = Path(sys.argv[1])
connection = duckdb.connect(config={"threads": 2})
connection.execute("LOAD iceberg")
version = connection.execute("""
    SELECT extension_version FROM duckdb_extensions()
    WHERE extension_name = 'iceberg' AND loaded
""").fetchone()
if not version or not version[0]:
    raise RuntimeError("Iceberg extension version unavailable")
print(f"DuckDB {duckdb.__version__}, Iceberg {version[0]}")

for name in ["sales", "totals", "rollup", "ranked", "minima", "maxima", "top_rows", "pairs"]:
    folder = root / name / "metadata"
    version = (folder / "version-hint.text").read_text().strip()
    path = str(folder / f"v{version}.metadata.json").replace("'", "''")
    connection.execute(f"CREATE VIEW {name} AS SELECT * FROM iceberg_scan('{path}')")

connection.execute("CREATE TABLE oracle(k BIGINT, amount BIGINT)")
rows = json.loads((root / "expected.json").read_text())
if rows:
    connection.executemany("INSERT INTO oracle VALUES (?, ?)", rows)
connection.execute("""
    CREATE VIEW grouped AS
    SELECT k, count(*) AS n, sum(amount)::BIGINT AS total, avg(amount) AS mean
    FROM oracle GROUP BY k
""")
for name, sql in {
    "sales": "SELECT * FROM oracle",
    "minima": "SELECT k, min(amount) FROM oracle GROUP BY k",
    "maxima": "SELECT k, max(amount) FROM oracle GROUP BY k",
    "top_rows": "SELECT * FROM oracle ORDER BY k, amount LIMIT 2",
    "pairs": "SELECT a.*, b.* FROM oracle a JOIN oracle b ON a.k = b.k",
    "totals": "SELECT * FROM grouped",
    "rollup": "SELECT total FROM grouped",
    "ranked": "SELECT *, row_number() OVER (ORDER BY k, amount) FROM oracle",
}.items():
    actual = bag(connection.execute(f"SELECT * FROM {name}").fetchall())
    expected = bag(connection.execute(sql).fetchall())
    if actual != expected:
        raise AssertionError((name, actual - expected, expected - actual))
