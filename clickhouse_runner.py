import os
import time
import duckdb
import clickhouse_connect
from clickhouse_connect.driver.tools import insert_file
from clickhouse_connect.driver.exceptions import Error as ClickHouseError
from tqdm import tqdm

def log(message):
    print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {message}")

class ClickHouseRunner:
    def  __init__(self, database='clickhouse_experiment', db_override = False, host='localhost', port=8123, username='default', password='test'):
        self.client = clickhouse_connect.get_client(host=host, port=port, username=username, password=password)
        self.database = database
        log(f"Connected to ClickHouse at {host}:{port} as {username}")
        if db_override:
            self.query(f"DROP DATABASE IF EXISTS {database}")
        self.query(f"CREATE DATABASE IF NOT EXISTS {database}")
        self.query(f"USE {database}")
        log(f"Using database {database}")
        
    def query(self, query, fatal=True, log_query = False):
        if log_query:
            query = query.replace('\n', ' ').strip()
            log(f"running:\t{query}")
        if fatal:
            return self.client.query(query)
        # else catch errors and return None
        try:
            return self.client.query(query).result_rows
        except ClickHouseError as e:
            log(f"Error executing query: {query}\n{e}")
            return None
    
    def duplicate_tables(self, table_versions):
        log("duplicating tables")
        for table, number_of_verions in table_versions.items():
            log(f"duplicating {table} => {table}_v1 ... {table}_v{number_of_verions}")
            sk = self.query(f"SELECT sorting_key FROM system.tables WHERE database = '{self.database}' AND name = '{table}';")
            sk = sk.result_rows[0][0]
            for version in range(1, number_of_verions + 1):
                q = f"CREATE TABLE {table}_v{version} ENGINE = MergeTree() ORDER BY ({sk}) AS SELECT * FROM {table};"
                self.query(q)
        
    def setup_tpcds(self, scale_factor=1):
        log(f"Setting up TPC-DS with scale factor: {scale_factor}")
        download_dir = os.path.join("data", f"tpcds_sf{scale_factor}")
        if os.path.exists(download_dir):
            log(f"Using existing TPC-DS data in {download_dir}")
        else:
            log(f"Generating TPC-DS data with scale factor {scale_factor}")
            os.makedirs(download_dir, exist_ok=True)

            # generate TPCDS data using DuckDB
            duckdb_conn = duckdb.connect(database=os.path.join(download_dir, f"tpcds_sf{scale_factor}.duckdb"), read_only=False)
            duckdb_conn.execute(f"CALL dsdgen(sf={scale_factor});")
            table_query = """
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = 'main'
            ORDER BY table_name;
            """
            table_names = duckdb_conn.execute(table_query).fetchall()
            table_names = [name[0] for name in table_names]
            # Dump each table to CSV
            for table in table_names:
                output_path = f"{download_dir}/{table}.csv"
                duckdb_conn.execute(f"COPY {table} TO '{output_path}' (HEADER, DELIMITER ',');")
                log(f"Exported {table} to {output_path}")
        
        with open(os.path.join("data", "clickhouse_tpcds_schema.sql"), 'r') as file:
            tpcds_schema_sql = file.read()
            statements = [stmt.strip() for stmt in tpcds_schema_sql.split(';') if stmt.strip()]
            for s in tqdm(statements, desc="Create tables"):
                conn.query(s)

        for fname in os.listdir(download_dir):
            if not fname.endswith(".csv"):
                continue
            log(f"Populating {fname}")
            table_name = fname[:-4]
            insert_file(self.client, table_name, os.path.join(download_dir, fname), fmt = "CSVWithNames", )
            result = self.query(f"SELECT COUNT(*) FROM {table_name}", log_query=True)
            log(result.result_rows)
        log("TPC-DS setup done.")

if __name__ == "__main__":
    conn = ClickHouseRunner(db_override=True)
    conn.setup_tpcds(scale_factor=1)
    conn.duplicate_tables({"store": 3})

