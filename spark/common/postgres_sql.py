"""Plain SQL on Postgres (Spark's JDBC writer can only append or overwrite, so TRUNCATE, row counts and
column lists are done here with psycopg2, on the driver)."""
import psycopg2
from psycopg2 import sql

from common import config


def _connect(layer):
    return psycopg2.connect(**config.pg_connect_args(layer))


def truncate_table(layer, schema, table):
    with _connect(layer) as con, con.cursor() as cur:
        cur.execute(sql.SQL("TRUNCATE TABLE {}.{}").format(sql.Identifier(schema), sql.Identifier(table)))


def count_rows(layer, schema, table):
    with _connect(layer) as con, con.cursor() as cur:
        cur.execute(sql.SQL("SELECT count(*) FROM {}.{}").format(sql.Identifier(schema), sql.Identifier(table)))
        return cur.fetchone()[0]


def table_columns(layer, schema, table):
    """Column names of a table, in table order."""
    with _connect(layer) as con, con.cursor() as cur:
        cur.execute("SELECT column_name FROM information_schema.columns "
                    "WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position", (schema, table))
        return [r[0] for r in cur.fetchall()]
