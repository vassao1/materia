import duckdb

PARQUET_PATH = "s3://materia-lakehouse-bronze/edits/*/*/*/*/*.parquet"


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
        CREATE OR REPLACE VIEW wiki_edits AS
        SELECT *
        FROM read_parquet('{PARQUET_PATH}', hive_partitioning = true)
    """)

    run_query(
        con,
        "1. Resumo Geral do Lakehouse (Bronze)",
        """
        SELECT
            COUNT(*) AS total_eventos,
            COUNT(DISTINCT wiki) AS total_wikis,
            MIN(year || '-' || month || '-' || day || ' ' || hour || 'h UTC') AS primeira_particao,
            MAX(year || '-' || month || '-' || day || ' ' || hour || 'h UTC') AS ultima_particao
        FROM wiki_edits
        """,
    )

    run_query(
        con,
        "2. Taxa de Bots por Wiki (Top 10 por volume)",
        """
        SELECT
            wiki,
            COUNT(*) AS total_edits,
            SUM(CASE WHEN is_bot THEN 1 ELSE 0 END) AS bot_edits,
            ROUND(100.0 * AVG(CASE WHEN is_bot THEN 1 ELSE 0 END), 1) AS bot_pct
        FROM wiki_edits
        GROUP BY wiki
        ORDER BY total_edits DESC
        LIMIT 10
        """,
    )

    run_query(
        con,
        "3. Páginas com Maior Frequência de Edição (Top 10)",
        """
        SELECT
            wiki,
            title,
            COUNT(*) AS edits
        FROM wiki_edits
        GROUP BY wiki, title
        ORDER BY edits DESC
        LIMIT 10
        """,
    )

    run_query(
        con,
        "4. Maiores Variações de Bytes (Top 10)",
        """
        SELECT
            wiki,
            title,
            "user",
            is_bot,
            event_type,
            bytes_diff
        FROM wiki_edits
        ORDER BY ABS(bytes_diff) DESC
        LIMIT 10
        """,
    )


if __name__ == "__main__":
    main()