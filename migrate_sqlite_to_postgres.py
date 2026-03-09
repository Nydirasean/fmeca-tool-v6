"""
Migration Script: SQLite (v3) -> PostgreSQL (v4)
Reads all data from the v3 SQLite database and inserts it into PostgreSQL.
Run this ONCE after setting up v4 to transfer your existing data.
"""

import os
import sys
import sqlite3
import psycopg2

# PostgreSQL connection settings (same as app.py)
DB_HOST = '10.109.118.164'
DB_PORT = '5432'
DB_NAME = 'fmeca_prod'
DB_USER = 'd.caro'
DB_PASS = 'rapidjewel80'

# Path to v3 SQLite database
SQLITE_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                           '..', '20260123_v3_fmeca_app', 'fmeca.db')


def migrate():
    # Connect to SQLite
    if not os.path.exists(SQLITE_PATH):
        print(f"ERROR: SQLite database not found at: {SQLITE_PATH}")
        print("Please update SQLITE_PATH in this script.")
        sys.exit(1)

    print(f"Source: {SQLITE_PATH}")
    print(f"Target: {DB_HOST}:{DB_PORT}/{DB_NAME}")
    print("=" * 60)

    sqlite_conn = sqlite3.connect(SQLITE_PATH)
    sqlite_conn.row_factory = sqlite3.Row

    # Connect to PostgreSQL
    pg_conn = psycopg2.connect(
        host=DB_HOST, port=DB_PORT, dbname=DB_NAME,
        user=DB_USER, password=DB_PASS
    )
    pg_cur = pg_conn.cursor()

    # Table migration order (respects foreign keys)
    tables = [
        'categories',
        'plant_areas',
        'asset_types',
        'variants',
        'failure_modes',
        'failure_effects',
        'failure_causes',
        'tasks',
        'cause_task_link',
        'ref_action_types',
        'ref_uom',
        'ref_colors',
        'ref_fmeca_values',
        'change_log'
    ]

    # Column mappings per table (SQLite column names)
    table_columns = {
        'categories': ['id', 'name', 'sort_order', 'created_at', 'updated_at'],
        'plant_areas': ['code', 'name', 'category_id', 'created_at', 'updated_at'],
        'asset_types': ['id', 'name', 'display_name', 'plant', 'created_at', 'updated_at'],
        'variants': ['id', 'asset_type_id', 'name', 'criticality', 'comment', 'is_approved', 'created_at', 'updated_at'],
        'failure_modes': ['id', 'asset_type_id', 'description', 'comment', 'is_dominant', 'likelihood', 'is_approved', 'created_at', 'updated_at'],
        'failure_effects': ['id', 'asset_type_id', 'description', 'comment', 'consequence', 'is_approved', 'created_at', 'updated_at'],
        'failure_causes': ['id', 'asset_type_id', 'description', 'comment', 'detection', 'is_approved', 'created_at', 'updated_at'],
        'tasks': ['id', 'variant_id', 'name', 'action_type', 'shutdown_required', 'interval_value', 'interval_uom', 'is_statutory', 'is_active', 'main_craft', 'comment', 'created_at', 'updated_at'],
        'cause_task_link': ['id', 'cause_id', 'task_id', 'created_at'],
        'ref_action_types': ['id', 'name', 'sort_order', 'created_at'],
        'ref_uom': ['id', 'code', 'days', 'sort_order', 'created_at'],
        'ref_colors': ['id', 'category', 'value', 'color', 'sort_order'],
        'ref_fmeca_values': ['id', 'type', 'rank', 'description', 'explanation'],
        'change_log': ['id', 'table_name', 'record_id', 'action', 'details', 'timestamp']
    }

    # Clear PostgreSQL tables in reverse order
    print("\nClearing existing PostgreSQL data...")
    for table in reversed(tables):
        pg_cur.execute(f'DELETE FROM {table}')
    pg_conn.commit()
    print("  Done.")

    # Migrate each table
    total_rows = 0
    for table in tables:
        # Get available columns from SQLite
        try:
            sqlite_cur = sqlite_conn.execute(f'SELECT * FROM {table} LIMIT 1')
            available_cols = [desc[0] for desc in sqlite_cur.description] if sqlite_cur.description else []
        except Exception:
            print(f"  SKIP: {table} (not in SQLite)")
            continue

        # Use only columns that exist in both SQLite and our expected list
        expected_cols = table_columns.get(table, [])
        cols_to_use = [c for c in expected_cols if c in available_cols]

        if not cols_to_use:
            print(f"  SKIP: {table} (no matching columns)")
            continue

        # Read all rows from SQLite
        col_list = ', '.join(cols_to_use)
        rows = sqlite_conn.execute(f'SELECT {col_list} FROM {table}').fetchall()

        if not rows:
            print(f"  {table}: 0 rows (empty)")
            continue

        # Insert into PostgreSQL
        placeholders = ', '.join(['%s'] * len(cols_to_use))
        insert_sql = f'INSERT INTO {table} ({col_list}) VALUES ({placeholders})'

        count = 0
        for row in rows:
            values = []
            for i, col in enumerate(cols_to_use):
                val = row[i]
                # Convert SQLite integer booleans to Python booleans for PostgreSQL
                if col in ('is_dominant', 'is_approved', 'is_statutory', 'is_active'):
                    val = bool(val) if val is not None else False
                values.append(val)
            try:
                pg_cur.execute(insert_sql, values)
                count += 1
            except Exception as e:
                print(f"    ERROR in {table} row: {e}")
                pg_conn.rollback()
                # Try to continue
                pg_conn = psycopg2.connect(
                    host=DB_HOST, port=DB_PORT, dbname=DB_NAME,
                    user=DB_USER, password=DB_PASS
                )
                pg_cur = pg_conn.cursor()

        pg_conn.commit()
        total_rows += count
        print(f"  {table}: {count} rows migrated")

    # Reset sequences
    print("\nResetting sequences...")
    for table in tables:
        if table == 'plant_areas':
            continue  # text primary key, no sequence
        try:
            pg_cur.execute(f"SELECT setval(pg_get_serial_sequence('{table}', 'id'), COALESCE((SELECT MAX(id) FROM {table}), 1))")
        except Exception:
            pg_conn.rollback()
    pg_conn.commit()
    print("  Done.")

    # Cleanup
    sqlite_conn.close()
    pg_cur.close()
    pg_conn.close()

    print(f"\n{'=' * 60}")
    print(f"  Migration complete! {total_rows} total rows transferred.")
    print(f"{'=' * 60}\n")


if __name__ == '__main__':
    migrate()
