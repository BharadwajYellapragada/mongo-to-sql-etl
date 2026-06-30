#!/usr/bin/env python3
"""Sync MongoDB collections to a relational DB (MySQL/PostgreSQL). Config-driven, upsert-based."""

import json
import argparse
import logging
from datetime import datetime
from typing import Any

from pymongo import MongoClient
import pymysql

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)


def load_config(path: str) -> dict:
    with open(path) as f:
        return json.load(f)


def flatten(doc: dict, prefix: str = "", sep: str = "_") -> dict:
    """Flatten nested dict; lists become JSON strings."""
    out = {}
    for k, v in doc.items():
        key = f"{prefix}{sep}{k}" if prefix else k
        if isinstance(v, dict):
            out.update(flatten(v, key, sep))
        elif isinstance(v, list):
            out[key] = json.dumps(v, default=str)
        elif isinstance(v, datetime):
            out[key] = v.strftime("%Y-%m-%d %H:%M:%S")
        else:
            out[key] = v
    return out


def coerce(value: Any, col_type: str) -> Any:
    if value is None:
        return None
    if col_type == "int":
        return int(value)
    if col_type == "float":
        return float(value)
    if col_type == "str":
        return str(value)
    return value


def ensure_table(cursor, table: str, columns: dict):
    type_map = {"int": "BIGINT", "float": "DOUBLE", "str": "TEXT"}
    col_defs = ", ".join(f"`{c}` {type_map.get(t, 'TEXT')}" for c, t in columns.items())
    cursor.execute(
        f"CREATE TABLE IF NOT EXISTS `{table}` (id VARCHAR(64) PRIMARY KEY, {col_defs})"
    )


def upsert(cursor, table: str, row: dict):
    cols = list(row.keys())
    placeholders = ", ".join(["%s"] * len(cols))
    updates = ", ".join(f"`{c}`=VALUES(`{c}`)" for c in cols)
    sql = (
        f"INSERT INTO `{table}` ({', '.join(f'`{c}`' for c in cols)}) "
        f"VALUES ({placeholders}) ON DUPLICATE KEY UPDATE {updates}"
    )
    cursor.execute(sql, list(row.values()))


def run_collection(mongo_db, sql_conn, collection_cfg: dict):
    coll_name = collection_cfg["collection"]
    table = collection_cfg.get("table", coll_name)
    columns = collection_cfg["columns"]
    query = collection_cfg.get("query", {})
    id_field = collection_cfg.get("id_field", "_id")

    coll = mongo_db[coll_name]
    docs = list(coll.find(query))
    log.info(f"{coll_name} -> {table}: {len(docs)} docs")

    with sql_conn.cursor() as cursor:
        ensure_table(cursor, table, columns)
        for doc in docs:
            flat = flatten(doc)
            row = {"id": str(flat.get(id_field, flat.get("_id", "")))}
            for col, col_type in columns.items():
                row[col] = coerce(flat.get(col), col_type)
            upsert(cursor, table, row)
        sql_conn.commit()

    log.info(f"  Done: {len(docs)} upserted into {table}")


def main():
    parser = argparse.ArgumentParser(description="Sync MongoDB collections to MySQL")
    parser.add_argument("--config", required=True, help="Path to ETL config JSON")
    args = parser.parse_args()

    cfg = load_config(args.config)

    mongo = MongoClient(cfg["mongo_uri"])
    mongo_db = mongo[cfg["mongo_db"]]

    sql_conn = pymysql.connect(
        host=cfg["mysql"]["host"],
        port=cfg["mysql"].get("port", 3306),
        user=cfg["mysql"]["user"],
        password=cfg["mysql"]["password"],
        database=cfg["mysql"]["database"],
        charset="utf8mb4",
    )

    for coll_cfg in cfg["collections"]:
        run_collection(mongo_db, sql_conn, coll_cfg)

    sql_conn.close()
    mongo.close()
    log.info("ETL complete")


if __name__ == "__main__":
    main()
