"""Silver -> Gold. Lee silver (Parquet), ejecuta los SQL de sql/gold/ con DuckDB
y guarda cada resultado como una tabla Parquet en el bucket gold.

Cada archivo .sql es UNA consulta SELECT; su nombre define la tabla:
    01_ventas_por_dia.sql  ->  gold/ventas/ventas_por_dia.parquet
Añadir una métrica nueva es solo añadir un archivo .sql (sin tocar este código).

Uso (desde la raíz del proyecto):
    python transform/build_gold.py
"""
import argparse
import io
import json
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pandas as pd

from run_silver import make_s3

ROOT = Path(__file__).resolve().parent.parent


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Silver -> Gold")
    p.add_argument("--sql-dir", default=str(ROOT / "sql" / "gold"))
    p.add_argument("--silver-bucket", default="silver")
    p.add_argument("--gold-bucket", default="gold")
    p.add_argument("--prefix", default="ventas", help="carpeta dentro de cada bucket")
    return p.parse_args()


def table_name(path: Path) -> str:
    """'01_ventas_por_dia.sql' -> 'ventas_por_dia'"""
    return path.stem.split("_", 1)[1]


def build(silver: pd.DataFrame, sql_dir) -> dict[str, pd.DataFrame]:
    """Ejecuta cada .sql sobre la vista 'silver_ventas'. Devuelve {tabla: DataFrame}."""
    con = duckdb.connect()  # base en memoria: no deja archivos
    con.register("silver_ventas", silver)
    try:
        return {
            table_name(path): con.execute(path.read_text(encoding="utf-8")).df()
            for path in sorted(Path(sql_dir).glob("*.sql"))
        }
    finally:
        con.close()


def to_parquet_bytes(df: pd.DataFrame) -> bytes:
    buf = io.BytesIO()
    df.to_parquet(buf, index=False)
    return buf.getvalue()


def run(s3, args: argparse.Namespace) -> dict:
    body = s3.get_object(Bucket=args.silver_bucket, Key=f"{args.prefix}/ventas.parquet")["Body"].read()
    silver = pd.read_parquet(io.BytesIO(body))
    if silver.empty:
        raise ValueError("silver está vacío: no hay nada que agregar")

    tables = build(silver, args.sql_dir)
    for name, df in tables.items():
        s3.put_object(Bucket=args.gold_bucket, Key=f"{args.prefix}/{name}.parquet", Body=to_parquet_bytes(df))

    report = {
        "silver_rows": len(silver),
        "tables": {name: len(df) for name, df in tables.items()},
        "run_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }
    s3.put_object(
        Bucket=args.gold_bucket,
        Key=f"{args.prefix}/_gold_report.json",
        Body=json.dumps(report, indent=2, ensure_ascii=False).encode("utf-8"),
    )
    return report


def main() -> None:
    args = parse_args()
    report = run(make_s3(), args)
    print(json.dumps(report, indent=2, ensure_ascii=False))
    print(f"\nGold escrito en s3://{args.gold_bucket}/{args.prefix}/")


if __name__ == "__main__":
    main()
