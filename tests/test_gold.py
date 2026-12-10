"""Pruebas de la capa gold.

Se recorre el camino real: datos corruptos -> limpieza -> Parquet de silver -> SQL de gold,
y se comprueba que los números de gold cuadran con lo que realmente hay en silver.
"""
import io
from pathlib import Path

import pandas as pd
import pytest

from build_gold import build
from clean import clean_records, load_rules
from corrupt import corrupt
from generate import generate_sales
from run_silver import to_parquet_bytes

ROOT = Path(__file__).resolve().parent.parent
RULES = load_rules(ROOT / "schemas" / "ventas.yaml")
SQL_DIR = ROOT / "sql" / "gold"


def is_net(rec) -> bool:
    return (rec["status"] or "desconocido") != "cancelado"


@pytest.fixture(scope="module")
def scenario():
    truth = generate_sales(1000, seed=77)
    dirty, _ = corrupt(truth, seed=77)
    clean, _, _ = clean_records(dirty, RULES)
    # mismo camino que en producción: pasar por Parquet
    silver = pd.read_parquet(io.BytesIO(to_parquet_bytes(clean)))
    return {"clean": clean, "tables": build(silver, SQL_DIR)}


def test_every_sql_file_becomes_a_table(scenario):
    assert set(scenario["tables"]) == {
        "ventas_por_dia",
        "ventas_por_ciudad_categoria",
        "top_productos_por_ciudad",
        "cancelaciones_por_metodo_pago",
    }


def test_daily_revenue_matches_silver(scenario):
    daily = scenario["tables"]["ventas_por_dia"]
    expected = sum(r["total"] for r in scenario["clean"] if is_net(r))
    assert daily["ingresos"].sum() == expected
    assert daily["pedidos"].sum() == sum(1 for r in scenario["clean"] if is_net(r))


def test_daily_cumulative_and_variation(scenario):
    daily = scenario["tables"]["ventas_por_dia"].sort_values("fecha").reset_index(drop=True)
    assert daily["ingresos_acumulados"].iloc[-1] == daily["ingresos"].sum()
    assert pd.isna(daily["variacion_vs_dia_anterior"].iloc[0])  # el primer día no tiene "día anterior"
    assert daily["variacion_vs_dia_anterior"].iloc[1] == daily["ingresos"].iloc[1] - daily["ingresos"].iloc[0]


def test_city_category_does_not_lose_revenue(scenario):
    table = scenario["tables"]["ventas_por_ciudad_categoria"]
    expected = sum(r["total"] for r in scenario["clean"] if is_net(r))
    assert table["ingresos"].sum() == expected


def test_city_percentages_add_up_to_100(scenario):
    table = scenario["tables"]["ventas_por_ciudad_categoria"]
    per_city = table.groupby("ciudad")["pct_de_la_ciudad"].sum()
    assert ((per_city - 100).abs() <= 0.5).all()  # tolerancia por el redondeo a 1 decimal


def test_unknown_cities_are_kept_visible(scenario):
    nulls_in_silver = sum(1 for r in scenario["clean"] if r["city"] is None and is_net(r))
    table = scenario["tables"]["ventas_por_ciudad_categoria"]
    assert nulls_in_silver > 0  # el escenario sí tiene ciudades nulas
    assert "(sin ciudad)" in set(table["ciudad"])


def test_top_products_are_ranked_and_limited(scenario):
    top = scenario["tables"]["top_productos_por_ciudad"]
    assert top["posicion"].min() == 1 and top["posicion"].max() <= 3
    for _, group in top.groupby("ciudad"):
        ordered = group.sort_values("posicion")
        assert list(ordered["ingresos"]) == sorted(ordered["ingresos"], reverse=True)


def test_cancellations_cover_all_orders(scenario):
    table = scenario["tables"]["cancelaciones_por_metodo_pago"]
    assert table["pedidos"].sum() == len(scenario["clean"])
    expected_cancelled = sum(1 for r in scenario["clean"] if r["status"] == "cancelado")
    assert table["cancelados"].sum() == expected_cancelled
    assert table["tasa_cancelacion_pct"].between(0, 100).all()


def test_money_and_counts_are_integers_not_floats(scenario):
    daily = scenario["tables"]["ventas_por_dia"]
    for col in ("pedidos", "unidades", "ingresos", "ingresos_acumulados"):
        assert pd.api.types.is_integer_dtype(daily[col]), f"{col} debería ser entero"
    top = scenario["tables"]["top_productos_por_ciudad"]
    assert pd.api.types.is_integer_dtype(top["ingresos"]) and pd.api.types.is_integer_dtype(top["unidades"])
