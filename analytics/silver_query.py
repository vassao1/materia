import duckdb

SILVER_PATH = "s3://materia-lakehouse-silver/edits/*/*/*/*/*.parquet"


def get_connection() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute("SET s3_region='us-east-1';")
    con.execute("SET s3_endpoint='localhost:4566';")
    con.execute("SET s3_use_ssl=false;")
    con.execute("SET s3_url_style='path';")
    con.execute("SET s3_access_key_id='test';")
    con.execute("SET s3_secret_access_key='test';")
    return con


def run_query(con: duckdb.DuckDBPyConnection, title: str, sql: str) -> None:
    print(f"\n=== {title} ===")
    con.sql(sql).show()


def main() -> None:
    con = get_connection()

    con.execute(f"""
        CREATE OR REPLACE VIEW wiki_silver AS
        SELECT *
        FROM read_parquet('{SILVER_PATH}', hive_partitioning = true)
    """)

    run_query(
        con,
        "1. Atividade por Projeto Wikimedia",
        """
        SELECT
            wiki_project,
            COUNT(*) AS total_edits,
            ROUND(100.0 * AVG(CASE WHEN is_bot THEN 1 ELSE 0 END), 1) AS bot_pct,
            SUM(bytes_diff) AS net_bytes
        FROM wiki_silver
        GROUP BY wiki_project
        ORDER BY total_edits DESC
        """,
    )

    run_query(
        con,
        "2. Porte das Edições: Humanos vs Bots",
        """
        SELECT
            edit_size,
            is_bot,
            COUNT(*) AS total_edits,
            ROUND(AVG(ABS(bytes_diff)), 1) AS avg_abs_bytes
        FROM wiki_silver
        GROUP BY edit_size, is_bot
        ORDER BY edit_size, is_bot
        """,
    )

    run_query(
        con,
        "3. Direção das Edições (Adição vs Remoção)",
        """
        SELECT
            edit_direction,
            COUNT(*) AS total_edits
        FROM wiki_silver
        GROUP BY edit_direction
        ORDER BY total_edits DESC
        """,
    )

    run_query(
        con,
        "4. Radar de Possível Vandalismo (Humanos removendo >= 5KB)",
        """
        SELECT
            event_time_utc,
            wiki,
            title,
            "user",
            bytes_diff
        FROM wiki_silver
        WHERE is_potential_vandalism = true
        ORDER BY bytes_diff ASC
        LIMIT 10
        """,
    )


if __name__ == "__main__":
    main()