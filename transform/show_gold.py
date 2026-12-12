"""Lee cada tabla Parquet de s3://gold/ventas/ y la imprime en la terminal.

Uso (desde la raíz del proyecto):
    python transform/show_gold.py
"""
import io

import pandas as pd

from run_silver import make_s3

GOLD_BUCKET = "gold"
PREFIX = "ventas/"


def list_tables(s3) -> list[str]:
    resp = s3.list_objects_v2(Bucket=GOLD_BUCKET, Prefix=PREFIX)
    files = resp.get("Contents", [])
    return [f["Key"] for f in files if f["Key"].endswith(".parquet")]


def read_table(s3, key: str) -> pd.DataFrame:
    resp = s3.get_object(Bucket=GOLD_BUCKET, Key=key)
    body = resp["Body"].read()
    return pd.read_parquet(io.BytesIO(body))


def main() -> None:
    s3 = make_s3()
    rutas = list_tables(s3)
    if not rutas:
        print("No hay tablas en gold: corre primero transform/build_gold.py")
        return

    for ruta in rutas:
        df = read_table(s3, ruta)
        nombre = ruta.removeprefix(PREFIX).removesuffix(".parquet")
        print(f"=== {nombre} ({len(df)} filas) ===")
        print(df.to_string(index=False))
        print()


if __name__ == "__main__":
    main()
