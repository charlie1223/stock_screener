"""本機 SQLite 資料庫。全專案只有這個模組直接碰資料庫。"""
from __future__ import annotations

import sqlite3
from pathlib import Path

import pandas as pd

from screener.data.schema import TABLES


def _to_sql_value(value):
    """pandas／numpy 的值轉成 sqlite3 接受的 Python 原生型別。"""
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    return value.item() if hasattr(value, "item") else value


def read_holders_readonly(path: Path | str) -> pd.DataFrame:
    """以唯讀方式讀另一個資料庫的 holders_weekly（不建表、不寫入；來源可能正被別的程式寫入）。"""
    path = Path(path)
    if not path.is_file():
        raise FileNotFoundError(f"找不到來源資料庫：{path}")
    connection = sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True, timeout=30)
    try:
        columns = ", ".join(TABLES["holders_weekly"]["columns"])
        return pd.read_sql_query(f"SELECT {columns} FROM holders_weekly", connection)
    finally:
        connection.close()


class Store:
    def __init__(self, path: Path | str):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(str(self.path), timeout=30)  # 兩次排程重疊時等待鎖，而不是 5 秒就失敗
        self._create_tables()

    def _create_tables(self) -> None:
        with self._conn:
            for name, spec in TABLES.items():
                columns = ", ".join(
                    f"{col} {kind} NOT NULL" if col in spec["pk"] else f"{col} {kind}"
                    for col, kind in spec["columns"].items()
                )
                keys = ", ".join(spec["pk"])
                self._conn.execute(f"CREATE TABLE IF NOT EXISTS {name} ({columns}, PRIMARY KEY ({keys}))")

    def upsert(self, table: str, df: pd.DataFrame) -> int:
        """寫入資料。主鍵相同的列只覆蓋 df 有提供的欄位，其餘欄位保留原值。回傳寫入列數。

        只覆蓋有提供的欄位，是因為有的資料表由多個來源各寫一欄
        （例如 market_daily 的外資現貨與期貨未平倉），不能互相清掉。
        """
        spec = TABLES[table]
        missing_keys = [key for key in spec["pk"] if key not in df.columns]
        if missing_keys:
            raise ValueError(f"{table} 缺少主鍵欄位：{', '.join(missing_keys)}")
        unknown = [str(column) for column in df.columns if column not in spec["columns"]]
        if unknown:
            raise ValueError(f"{table} 沒有這些欄位：{', '.join(unknown)}")
        if df.empty:
            return 0
        null_keys = [key for key in spec["pk"] if df[key].isna().any()]
        if null_keys:
            raise ValueError(f"{table} 的主鍵欄位有空值：{', '.join(null_keys)}")
        columns = [column for column in spec["columns"] if column in df.columns]
        updates = [column for column in columns if column not in spec["pk"]]
        frame = df[columns]
        rows = [tuple(_to_sql_value(v) for v in record) for record in frame.itertuples(index=False, name=None)]
        placeholders = ", ".join("?" for _ in columns)
        action = "UPDATE SET " + ", ".join(f"{c} = excluded.{c}" for c in updates) if updates else "NOTHING"
        sql = (
            f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({placeholders}) "
            f"ON CONFLICT ({', '.join(spec['pk'])}) DO {action}"
        )
        with self._conn:
            self._conn.executemany(sql, rows)
        return len(rows)

    def read(
        self,
        table: str,
        *,
        start: str | None = None,
        end: str | None = None,
        stock_ids=None,
        date_column: str = "date",
    ) -> pd.DataFrame:
        spec = TABLES[table]
        columns = list(spec["columns"])
        sql = f"SELECT {', '.join(columns)} FROM {table}"
        where, params = [], []
        if start is not None:
            where.append(f"{date_column} >= ?")
            params.append(start)
        if end is not None:
            where.append(f"{date_column} <= ?")
            params.append(end)
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += " ORDER BY " + ", ".join(spec["pk"])
        df = pd.read_sql_query(sql, self._conn, params=params)
        if stock_ids is not None:
            df = df[df["stock_id"].isin(set(stock_ids))].reset_index(drop=True)
        return df

    def holder_keys(self) -> set[tuple[str, str]]:
        """holders_weekly 裡已有的（代號、日期）。"""
        return set(self._conn.execute("SELECT DISTINCT stock_id, date FROM holders_weekly").fetchall())

    def insert_missing(self, table: str, df: pd.DataFrame) -> int:
        """只寫入主鍵還不存在的列，已有的列完全不動。回傳實際寫入的列數。df 要有該表全部欄位。"""
        columns = list(TABLES[table]["columns"])
        rows = [tuple(_to_sql_value(v) for v in r) for r in df[columns].itertuples(index=False, name=None)]
        sql = (f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({', '.join('?' for _ in columns)}) "
               f"ON CONFLICT ({', '.join(TABLES[table]['pk'])}) DO NOTHING")
        before = self._conn.total_changes
        with self._conn:
            self._conn.executemany(sql, rows)
        return self._conn.total_changes - before

    def dates(self, table: str, date_column: str = "date") -> list[str]:
        cursor = self._conn.execute(f"SELECT DISTINCT {date_column} FROM {table} ORDER BY {date_column}")
        return [row[0] for row in cursor.fetchall()]

    def log_sync(self, dataset: str, date: str, status: str, rows: int, fetched_at: str) -> None:
        with self._conn:
            self._conn.execute(
                "INSERT OR REPLACE INTO sync_log (dataset, date, status, rows, fetched_at) VALUES (?, ?, ?, ?, ?)",
                (dataset, date, status, int(rows), fetched_at),
            )

    def sync_status(self, dataset: str) -> dict[str, str]:
        cursor = self._conn.execute("SELECT date, status FROM sync_log WHERE dataset = ?", (dataset,))
        return dict(cursor.fetchall())

    def last_ok_fetch(self, dataset: str) -> str | None:
        cursor = self._conn.execute(
            "SELECT MAX(fetched_at) FROM sync_log WHERE dataset = ? AND status = 'ok'", (dataset,)
        )
        return cursor.fetchone()[0]

    def close(self) -> None:
        self._conn.close()
