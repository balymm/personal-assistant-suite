import argparse
import asyncio
import os
import re
from pathlib import Path

import asyncpg


ROOT = Path(__file__).resolve().parents[1]


def load_dotenv(path: Path) -> None:
    if not path.exists():
        return
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


def validate_schema(schema: str) -> str:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", schema):
        raise SystemExit(
            "Schema name must contain only letters, digits and underscores, "
            "and must not start with a digit."
        )
    return schema


async def main() -> None:
    parser = argparse.ArgumentParser(description="Create isolated assistant tables in a PostgreSQL schema.")
    parser.add_argument("schema", help="PostgreSQL schema name, for example assistant_other_user")
    args = parser.parse_args()

    schema = validate_schema(args.schema)
    load_dotenv(ROOT / ".env")

    conn = await asyncpg.connect(
        host=os.getenv("PGHOST", "localhost"),
        port=int(os.getenv("PGPORT", "5432")),
        database=os.getenv("PGDATABASE", "assistant_db"),
        user=os.getenv("PGUSER"),
        password=os.getenv("PGPASSWORD"),
    )
    try:
        await conn.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        await conn.execute(f"SET search_path TO {schema}")
        await conn.execute((ROOT / "schema.sql").read_text(encoding="utf-8"))
        rows = await conn.fetch(
            """
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = $1
            ORDER BY table_name
            """,
            schema,
        )
    finally:
        await conn.close()

    print(f"created schema: {schema}")
    print("tables: " + ", ".join(row["table_name"] for row in rows))


if __name__ == "__main__":
    asyncio.run(main())
