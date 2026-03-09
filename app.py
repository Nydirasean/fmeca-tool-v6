"""
FMECA Tool v6 - Crystalise Asset Management
Flask backend with PostgreSQL, complete CRUD, validation, audit logging, export capabilities,
variant copy, and asset type clone features.
"""

import os
import sys
import re
import csv
import json
from io import BytesIO, StringIO
from datetime import datetime
from flask import Flask, render_template, jsonify, request, send_file, g
import psycopg2
import psycopg2.pool

# Handle PyInstaller bundled exe paths
if getattr(sys, 'frozen', False):
    BASE_DIR = sys._MEIPASS
else:
    BASE_DIR = os.path.dirname(os.path.abspath(__file__))

app = Flask(__name__, template_folder=os.path.join(BASE_DIR, 'templates'),
            static_folder=os.path.join(BASE_DIR, 'static'))

# Database connection settings from environment variables
DB_HOST = os.environ.get('DB_HOST', '10.109.118.164')
DB_PORT = os.environ.get('DB_PORT', '5432')
DB_NAME = os.environ.get('DB_NAME', 'fmeca_prod')
DB_USER = os.environ.get('DB_USER', 'd.caro')
DB_PASS = os.environ.get('DB_PASS', 'rapidjewel80')

# =============================================================================
# VALIDATION RULES
# =============================================================================

VALIDATION_RULES = {
    'categories': {
        'name': {'required': True, 'max_length': 100}
    },
    'plant_areas': {
        'code': {'required': True, 'max_length': 10, 'pattern': r'^[A-Z0-9_]+$'},
        'name': {'required': True, 'max_length': 100}
    },
    'asset_types': {
        'name': {'max_length': 200},
        'display_name': {'required': True, 'max_length': 200},
        'plant': {'required': True, 'max_length': 10}
    },
    'variants': {
        'name': {'required': True, 'max_length': 200},
        'criticality': {'max_length': 50},
        'comment': {'max_length': 2000}
    },
    'failure_modes': {
        'description': {'required': True, 'max_length': 500},
        'comment': {'max_length': 2000},
        'likelihood': {'enum': ['Very Likely', 'Likely', 'Possible', 'Unlikely', 'Very Unlikely', '']},
        'is_dominant': {'type': 'boolean'}
    },
    'failure_effects': {
        'description': {'required': True, 'max_length': 500},
        'comment': {'max_length': 2000},
        'consequence': {'enum': ['Catastrophic', 'Critical', 'Major', 'Minor', '']}
    },
    'failure_causes': {
        'description': {'required': True, 'max_length': 500},
        'comment': {'max_length': 2000},
        'detection': {'enum': ['Very Low', 'Low', 'Moderate', 'High', 'Very High', '']}
    },
    'tasks': {
        'name': {'required': True, 'max_length': 500},
        'action_type': {'max_length': 100},
        'interval_value': {'type': 'number', 'min': 0, 'max': 99999},
        'interval_uom': {'max_length': 50},
        'main_craft': {'max_length': 100},
        'comment': {'max_length': 2000},
        'shutdown_required': {'max_length': 50},
        'is_statutory': {'type': 'boolean'},
        'is_active': {'type': 'boolean'}
    },
    'ref_action_types': {
        'name': {'required': True, 'max_length': 100}
    },
    'ref_uom': {
        'code': {'required': True, 'max_length': 50},
        'days': {'required': True, 'type': 'number', 'min': 0, 'max': 99999}
    }
}

# Default reference data
DEFAULT_ACTION_TYPES = [
    'Condition Monitoring', 'Failure Finding', 'Inspection',
    'Lubrication', 'Overhaul', 'Replacement', 'Servicing', 'Testing'
]

DEFAULT_UOMS = [
    ('Hours', 0.042), ('Daily', 1), ('Weekly', 7), ('Fortnightly', 14),
    ('Monthly', 30), ('Quarterly', 91), ('6-Monthly', 182),
    ('Annually', 365), ('2-Yearly', 730), ('5-Yearly', 1825)
]

DEFAULT_FMECA_VALUES = {
    'likelihood': ['Very Likely', 'Likely', 'Possible', 'Unlikely', 'Very Unlikely'],
    'consequence': ['Catastrophic', 'Critical', 'Major', 'Minor'],
    'detection': ['Very Low', 'Low', 'Moderate', 'High', 'Very High']
}

DEFAULT_COLORS = {
    'likelihood': [
        ('Very Likely', '#ef4444'), ('Likely', '#f97316'), ('Possible', '#f59e0b'),
        ('Unlikely', '#84cc16'), ('Very Unlikely', '#22c55e')
    ],
    'consequence': [
        ('Catastrophic', '#ef4444'), ('Critical', '#f97316'),
        ('Major', '#f59e0b'), ('Minor', '#22c55e')
    ],
    'detection': [
        ('Very Low', '#ef4444'), ('Low', '#f97316'), ('Moderate', '#f59e0b'),
        ('High', '#84cc16'), ('Very High', '#22c55e')
    ]
}

DEFAULT_PLANTS = [
    ('CS', 'Crushing & Sorting'),
    ('PR', 'Primary Rejection'),
    ('FP', 'Final Product'),
    ('GEN', 'Generic')
]

DEFAULT_CATEGORIES = [
    ('Lithium Processing', 1),
    ('Iron Ore', 2),
    ('Oil and Gas', 3),
    ('Non Process Infrastructure', 4),
    ('General', 5)
]


# =============================================================================
# DATABASE HELPERS
# =============================================================================

# Connection pool: min 1, max 5 connections reused across requests
_pool = None

def _get_pool():
    global _pool
    if _pool is None:
        _pool = psycopg2.pool.ThreadedConnectionPool(
            minconn=1, maxconn=5,
            host=DB_HOST, port=DB_PORT, dbname=DB_NAME,
            user=DB_USER, password=DB_PASS
        )
    return _pool


def get_db():
    """Get a DB connection for the current request (pooled).
    The connection is automatically returned to the pool at request end."""
    if 'db_conn' not in g:
        g.db_conn = _get_pool().getconn()
        g.db_conn.autocommit = False
    return g.db_conn


@app.teardown_appcontext
def _return_db(exc):
    """Return connection to pool after every request, no matter what."""
    conn = g.pop('db_conn', None)
    if conn is not None:
        try:
            if exc:
                conn.rollback()
            elif not conn.closed:
                conn.rollback()  # rollback any uncommitted work
        except Exception:
            pass
        try:
            _get_pool().putconn(conn)
        except Exception:
            try:
                conn.close()
            except Exception:
                pass


def get_db_direct():
    """Get a standalone connection (NOT pooled). Caller must close it.
    Use only for init_db() and other startup tasks outside request context."""
    conn = psycopg2.connect(
        host=DB_HOST, port=DB_PORT, dbname=DB_NAME,
        user=DB_USER, password=DB_PASS
    )
    conn.autocommit = False
    return conn


def dict_row(cursor):
    """Convert cursor results to list of dicts."""
    if cursor.description is None:
        return []
    columns = [col.name for col in cursor.description]
    return [dict(zip(columns, row)) for row in cursor.fetchall()]


def dict_one(cursor):
    """Convert single cursor result to dict."""
    if cursor.description is None:
        return None
    columns = [col.name for col in cursor.description]
    row = cursor.fetchone()
    if row is None:
        return None
    return dict(zip(columns, row))


def validate_data(table_name, data):
    """Validate data against rules. Returns (cleaned_data, errors_dict)."""
    rules = VALIDATION_RULES.get(table_name, {})
    errors = {}
    cleaned = {}

    for field, rule in rules.items():
        value = data.get(field)

        if value == '' and not rule.get('required'):
            value = None

        if rule.get('required'):
            if value is None or (isinstance(value, str) and value.strip() == ''):
                errors[field] = f'{field.replace("_", " ").title()} is required'
                continue

        if value is None:
            cleaned[field] = None
            continue

        if isinstance(value, str):
            value = value.strip()

        if rule.get('type') == 'number':
            try:
                value = float(value) if value != '' else None
                if value is not None:
                    if 'min' in rule and value < rule['min']:
                        errors[field] = f'Must be at least {rule["min"]}'
                    if 'max' in rule and value > rule['max']:
                        errors[field] = f'Must be at most {rule["max"]}'
            except (ValueError, TypeError):
                errors[field] = 'Must be a valid number'
                continue

        if rule.get('type') == 'boolean':
            value = True if value in (True, 1, '1', 'true', 'on') else False

        if rule.get('max_length') and isinstance(value, str) and len(value) > rule['max_length']:
            errors[field] = f'Must be {rule["max_length"]} characters or less'

        if rule.get('enum') and value is not None and value not in rule['enum']:
            errors[field] = f'Invalid value'

        if rule.get('pattern') and value and isinstance(value, str):
            if not re.match(rule['pattern'], value):
                errors[field] = 'Invalid format (uppercase letters, numbers, underscores only)'

        cleaned[field] = value

    return cleaned, errors


def log_change(cur, table_name, record_id, action, old_data=None, new_data=None):
    """Log a change to the audit log."""
    details = json.dumps({
        'old': old_data,
        'new': new_data
    }, default=str)
    cur.execute('''
        INSERT INTO change_log (table_name, record_id, action, details, timestamp)
        VALUES (%s, %s, %s, %s, NOW())
    ''', (table_name, str(record_id) if record_id else None, action, details))


def api_success(data=None, status=200):
    return jsonify({'success': True, 'data': data}), status


def slugify(text):
    """Convert display name to a clean internal name slug."""
    s = (text or '').lower().strip()
    s = re.sub(r'[^a-z0-9\s_-]', '', s)
    s = re.sub(r'[\s-]+', '_', s)
    s = re.sub(r'^_+|_+$', '', s)
    return s


def ensure_unique_asset_name(cur, name, exclude_id=None):
    """Check if an asset_type name exists. If so, append _2, _3, etc. Returns a unique name."""
    base = name
    candidate = base
    counter = 2
    while True:
        if exclude_id:
            cur.execute('SELECT id FROM asset_types WHERE name = %s AND id != %s', (candidate, exclude_id))
        else:
            cur.execute('SELECT id FROM asset_types WHERE name = %s', (candidate,))
        if not cur.fetchone():
            return candidate
        candidate = f'{base}_{counter}'
        counter += 1


def api_error(error, status=400, errors=None):
    resp = {'success': False, 'error': error}
    if errors:
        resp['errors'] = errors
    return jsonify(resp), status


# =============================================================================
# DATABASE INITIALIZATION
# =============================================================================

def init_db():
    """Initialize database schema and seed defaults."""
    conn = get_db_direct()
    cur = conn.cursor()

    # Core tables
    cur.execute('''
        CREATE TABLE IF NOT EXISTS categories (
            id SERIAL PRIMARY KEY,
            name TEXT NOT NULL UNIQUE,
            sort_order INTEGER DEFAULT 0,
            created_at TIMESTAMP DEFAULT NOW(),
            updated_at TIMESTAMP DEFAULT NOW()
        )
    ''')

    cur.execute('''
        CREATE TABLE IF NOT EXISTS plant_areas (
            code TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            category_id INTEGER REFERENCES categories(id),
            created_at TIMESTAMP DEFAULT NOW(),
            updated_at TIMESTAMP DEFAULT NOW()
        )
    ''')

    cur.execute('''
        CREATE TABLE IF NOT EXISTS asset_types (
            id SERIAL PRIMARY KEY,
            name TEXT NOT NULL,
            display_name TEXT NOT NULL,
            plant TEXT NOT NULL,
            created_at TIMESTAMP DEFAULT NOW(),
            updated_at TIMESTAMP DEFAULT NOW()
        )
    ''')

    cur.execute('''
        CREATE TABLE IF NOT EXISTS variants (
            id SERIAL PRIMARY KEY,
            asset_type_id INTEGER NOT NULL REFERENCES asset_types(id),
            name TEXT NOT NULL,
            criticality TEXT,
            comment TEXT,
            is_approved BOOLEAN DEFAULT FALSE,
            created_at TIMESTAMP DEFAULT NOW(),
            updated_at TIMESTAMP DEFAULT NOW()
        )
    ''')

    cur.execute('''
        CREATE TABLE IF NOT EXISTS failure_modes (
            id SERIAL PRIMARY KEY,
            asset_type_id INTEGER NOT NULL REFERENCES asset_types(id),
            description TEXT NOT NULL,
            comment TEXT,
            is_dominant BOOLEAN DEFAULT FALSE,
            likelihood TEXT,
            is_approved BOOLEAN DEFAULT FALSE,
            created_at TIMESTAMP DEFAULT NOW(),
            updated_at TIMESTAMP DEFAULT NOW()
        )
    ''')

    cur.execute('''
        CREATE TABLE IF NOT EXISTS failure_effects (
            id SERIAL PRIMARY KEY,
            asset_type_id INTEGER NOT NULL REFERENCES asset_types(id),
            description TEXT NOT NULL,
            comment TEXT,
            consequence TEXT,
            is_approved BOOLEAN DEFAULT FALSE,
            created_at TIMESTAMP DEFAULT NOW(),
            updated_at TIMESTAMP DEFAULT NOW()
        )
    ''')

    cur.execute('''
        CREATE TABLE IF NOT EXISTS failure_causes (
            id SERIAL PRIMARY KEY,
            asset_type_id INTEGER NOT NULL REFERENCES asset_types(id),
            description TEXT NOT NULL,
            comment TEXT,
            detection TEXT,
            is_approved BOOLEAN DEFAULT FALSE,
            created_at TIMESTAMP DEFAULT NOW(),
            updated_at TIMESTAMP DEFAULT NOW()
        )
    ''')

    cur.execute('''
        CREATE TABLE IF NOT EXISTS tasks (
            id SERIAL PRIMARY KEY,
            variant_id INTEGER NOT NULL REFERENCES variants(id),
            name TEXT NOT NULL,
            action_type TEXT,
            shutdown_required TEXT,
            interval_value DOUBLE PRECISION,
            interval_uom TEXT,
            is_statutory BOOLEAN DEFAULT FALSE,
            is_active BOOLEAN DEFAULT FALSE,
            main_craft TEXT,
            comment TEXT,
            created_at TIMESTAMP DEFAULT NOW(),
            updated_at TIMESTAMP DEFAULT NOW()
        )
    ''')

    cur.execute('''
        CREATE TABLE IF NOT EXISTS cause_task_link (
            id SERIAL PRIMARY KEY,
            cause_id INTEGER NOT NULL REFERENCES failure_causes(id),
            task_id INTEGER NOT NULL REFERENCES tasks(id),
            created_at TIMESTAMP DEFAULT NOW(),
            UNIQUE(cause_id, task_id)
        )
    ''')

    cur.execute('''
        CREATE TABLE IF NOT EXISTS ref_action_types (
            id SERIAL PRIMARY KEY,
            name TEXT NOT NULL UNIQUE,
            sort_order INTEGER DEFAULT 0,
            created_at TIMESTAMP DEFAULT NOW()
        )
    ''')

    cur.execute('''
        CREATE TABLE IF NOT EXISTS ref_uom (
            id SERIAL PRIMARY KEY,
            code TEXT NOT NULL UNIQUE,
            days DOUBLE PRECISION NOT NULL DEFAULT 0,
            sort_order INTEGER DEFAULT 0,
            created_at TIMESTAMP DEFAULT NOW()
        )
    ''')

    cur.execute('''
        CREATE TABLE IF NOT EXISTS ref_colors (
            id SERIAL PRIMARY KEY,
            category TEXT NOT NULL,
            value TEXT NOT NULL,
            color TEXT NOT NULL,
            sort_order INTEGER DEFAULT 0,
            UNIQUE(category, value)
        )
    ''')

    cur.execute('''
        CREATE TABLE IF NOT EXISTS ref_fmeca_values (
            id SERIAL PRIMARY KEY,
            type TEXT NOT NULL,
            rank DOUBLE PRECISION,
            description TEXT,
            explanation TEXT
        )
    ''')

    cur.execute('''
        CREATE TABLE IF NOT EXISTS change_log (
            id SERIAL PRIMARY KEY,
            table_name TEXT NOT NULL,
            record_id TEXT,
            action TEXT NOT NULL,
            details TEXT,
            timestamp TIMESTAMP DEFAULT NOW()
        )
    ''')

    # Indexes
    cur.execute('CREATE INDEX IF NOT EXISTS idx_asset_types_plant ON asset_types(plant)')
    cur.execute('CREATE INDEX IF NOT EXISTS idx_variants_asset_type ON variants(asset_type_id)')
    cur.execute('CREATE INDEX IF NOT EXISTS idx_failure_modes_asset_type ON failure_modes(asset_type_id)')
    cur.execute('CREATE INDEX IF NOT EXISTS idx_failure_effects_asset_type ON failure_effects(asset_type_id)')
    cur.execute('CREATE INDEX IF NOT EXISTS idx_failure_causes_asset_type ON failure_causes(asset_type_id)')
    cur.execute('CREATE INDEX IF NOT EXISTS idx_tasks_variant ON tasks(variant_id)')
    cur.execute('CREATE INDEX IF NOT EXISTS idx_cause_task_link_cause ON cause_task_link(cause_id)')
    cur.execute('CREATE INDEX IF NOT EXISTS idx_cause_task_link_task ON cause_task_link(task_id)')
    cur.execute('CREATE INDEX IF NOT EXISTS idx_change_log_table ON change_log(table_name)')
    cur.execute('CREATE INDEX IF NOT EXISTS idx_change_log_timestamp ON change_log(timestamp)')
    cur.execute('CREATE INDEX IF NOT EXISTS idx_plant_areas_category ON plant_areas(category_id)')
    cur.execute('CREATE INDEX IF NOT EXISTS idx_asset_types_name ON asset_types(name)')

    # Seed reference data only if empty
    cur.execute('SELECT COUNT(*) FROM ref_action_types')
    if cur.fetchone()[0] == 0:
        for i, name in enumerate(DEFAULT_ACTION_TYPES):
            cur.execute('INSERT INTO ref_action_types (name, sort_order) VALUES (%s, %s)', (name, i))

    cur.execute('SELECT COUNT(*) FROM ref_uom')
    if cur.fetchone()[0] == 0:
        for i, (code, days) in enumerate(DEFAULT_UOMS):
            cur.execute('INSERT INTO ref_uom (code, days, sort_order) VALUES (%s, %s, %s)', (code, days, i))

    cur.execute('SELECT COUNT(*) FROM ref_fmeca_values')
    if cur.fetchone()[0] == 0:
        type_map = {'likelihood': 'Occurrence', 'consequence': 'Severity', 'detection': 'Detectability'}
        for category, values in DEFAULT_FMECA_VALUES.items():
            db_type = type_map.get(category, category)
            for i, val in enumerate(values):
                cur.execute('INSERT INTO ref_fmeca_values (type, rank, description) VALUES (%s, %s, %s)',
                            (db_type, len(values) - i, val))

    cur.execute('SELECT COUNT(*) FROM ref_colors')
    if cur.fetchone()[0] == 0:
        for category, items in DEFAULT_COLORS.items():
            for i, (value, color) in enumerate(items):
                cur.execute('INSERT INTO ref_colors (category, value, color, sort_order) VALUES (%s, %s, %s, %s)',
                            (category, value, color, i))

    cur.execute('SELECT COUNT(*) FROM categories')
    if cur.fetchone()[0] == 0:
        for name, sort_order in DEFAULT_CATEGORIES:
            cur.execute('INSERT INTO categories (name, sort_order) VALUES (%s, %s)', (name, sort_order))

    cur.execute('SELECT COUNT(*) FROM plant_areas')
    if cur.fetchone()[0] == 0:
        for code, name in DEFAULT_PLANTS:
            cur.execute('INSERT INTO plant_areas (code, name) VALUES (%s, %s)', (code, name))

    conn.commit()
    cur.close()
    conn.close()


# =============================================================================
# PAGE ROUTES
# =============================================================================

@app.route('/')
def index():
    return render_template('index.html')


# =============================================================================
# CATEGORIES
# =============================================================================

@app.route('/api/categories', methods=['GET'])
def get_categories():
    conn = get_db()
    cur = conn.cursor()
    cur.execute('''
        SELECT c.id, c.name, c.sort_order,
               COUNT(p.code) as plant_count
        FROM categories c
        LEFT JOIN plant_areas p ON p.category_id = c.id
        GROUP BY c.id, c.name, c.sort_order
        ORDER BY c.sort_order
    ''')
    categories = dict_row(cur)
    cur.close()
    return api_success(categories)


@app.route('/api/categories', methods=['POST'])
def create_category():
    data = request.get_json()
    cleaned, errors = validate_data('categories', data)
    if errors:
        return api_error('Validation failed', 400, errors)

    conn = get_db()
    cur = conn.cursor()
    cur.execute('SELECT COALESCE(MAX(sort_order), 0) FROM categories')
    max_order = cur.fetchone()[0]
    try:
        cur.execute('INSERT INTO categories (name, sort_order) VALUES (%s, %s) RETURNING id',
                     (cleaned['name'], max_order + 1))
        cat_id = cur.fetchone()[0]
        log_change(cur, 'categories', cat_id, 'CREATE', new_data=cleaned)
        conn.commit()
    except psycopg2.IntegrityError:
        conn.rollback()
        cur.close()
        return api_error('Category name already exists', 400, {'name': 'This name is already in use'})
    cur.close()
    return api_success({'id': cat_id, 'name': cleaned['name']}, 201)


@app.route('/api/categories/<int:cat_id>', methods=['PUT'])
def update_category(cat_id):
    data = request.get_json()
    name = (data.get('name') or '').strip()
    if not name:
        return api_error('Validation failed', 400, {'name': 'Name is required'})

    conn = get_db()
    cur = conn.cursor()
    cur.execute('SELECT * FROM categories WHERE id = %s', (cat_id,))
    old = dict_one(cur)
    if not old:
        cur.close()
        return api_error('Category not found', 404)

    cur.execute('UPDATE categories SET name = %s, updated_at = NOW() WHERE id = %s', (name, cat_id))
    log_change(cur, 'categories', cat_id, 'UPDATE', old_data=old, new_data={'name': name})
    conn.commit()
    cur.close()
    return api_success({'id': cat_id, 'name': name})


@app.route('/api/categories/<int:cat_id>', methods=['DELETE'])
def delete_category(cat_id):
    conn = get_db()
    cur = conn.cursor()
    cur.execute('SELECT COUNT(*) FROM plant_areas WHERE category_id = %s', (cat_id,))
    count = cur.fetchone()[0]
    if count > 0:
        cur.close()
        return api_error(f'Cannot delete: {count} plant area(s) use this category', 400)

    cur.execute('SELECT * FROM categories WHERE id = %s', (cat_id,))
    old = dict_one(cur)
    if not old:
        cur.close()
        return api_error('Category not found', 404)

    cur.execute('DELETE FROM categories WHERE id = %s', (cat_id,))
    log_change(cur, 'categories', cat_id, 'DELETE', old_data=old)
    conn.commit()
    cur.close()
    return api_success({'deleted': cat_id})


# =============================================================================
# PLANT AREAS
# =============================================================================

@app.route('/api/plants', methods=['GET'])
def get_plants():
    conn = get_db()
    cur = conn.cursor()
    cur.execute('''
        SELECT p.code, p.name, p.category_id,
               COALESCE(c.name, 'Uncategorized') as category_name,
               COUNT(a.id) as asset_count
        FROM plant_areas p
        LEFT JOIN categories c ON c.id = p.category_id
        LEFT JOIN asset_types a ON a.plant = p.code
        GROUP BY p.code, p.name, p.category_id, c.name, c.sort_order
        ORDER BY c.sort_order, p.code
    ''')
    plants = dict_row(cur)
    cur.close()
    return api_success(plants)


@app.route('/api/plants', methods=['POST'])
def create_plant():
    data = request.get_json()
    cleaned, errors = validate_data('plant_areas', data)
    if errors:
        return api_error('Validation failed', 400, errors)

    category_id = data.get('category_id')
    conn = get_db()
    cur = conn.cursor()
    cur.execute('SELECT code FROM plant_areas WHERE code = %s', (cleaned['code'],))
    if cur.fetchone():
        cur.close()
        return api_error('Plant code already exists', 400, {'code': 'This code is already in use'})

    cur.execute('INSERT INTO plant_areas (code, name, category_id) VALUES (%s, %s, %s)',
                 (cleaned['code'], cleaned['name'], category_id))
    log_change(cur, 'plant_areas', cleaned['code'], 'CREATE', new_data={**cleaned, 'category_id': category_id})
    conn.commit()
    cur.close()
    return api_success({'code': cleaned['code'], 'name': cleaned['name'], 'category_id': category_id}, 201)


@app.route('/api/plants/<code>', methods=['PUT'])
def update_plant(code):
    data = request.get_json()
    name = (data.get('name') or '').strip()
    if not name:
        return api_error('Validation failed', 400, {'name': 'Name is required'})

    category_id = data.get('category_id')
    conn = get_db()
    cur = conn.cursor()
    cur.execute('SELECT * FROM plant_areas WHERE code = %s', (code,))
    old = dict_one(cur)
    if not old:
        cur.close()
        return api_error('Plant not found', 404)

    cur.execute('UPDATE plant_areas SET name = %s, category_id = %s, updated_at = NOW() WHERE code = %s',
                 (name, category_id, code))
    log_change(cur, 'plant_areas', code, 'UPDATE', old_data=old,
               new_data={'code': code, 'name': name, 'category_id': category_id})
    conn.commit()
    cur.close()
    return api_success({'code': code, 'name': name, 'category_id': category_id})


@app.route('/api/plants/<code>', methods=['DELETE'])
def delete_plant(code):
    conn = get_db()
    cur = conn.cursor()
    cur.execute('SELECT COUNT(*) FROM asset_types WHERE plant = %s', (code,))
    count = cur.fetchone()[0]
    if count > 0:
        cur.close()
        return api_error(f'Cannot delete: {count} asset(s) use this plant area', 400)

    cur.execute('SELECT * FROM plant_areas WHERE code = %s', (code,))
    old = dict_one(cur)
    if not old:
        cur.close()
        return api_error('Plant not found', 404)

    cur.execute('DELETE FROM plant_areas WHERE code = %s', (code,))
    log_change(cur, 'plant_areas', code, 'DELETE', old_data=old)
    conn.commit()
    cur.close()
    return api_success({'deleted': code})


# =============================================================================
# ASSET TYPES
# =============================================================================

@app.route('/api/asset-types', methods=['GET'])
def get_asset_types():
    plant = request.args.get('plant')
    category_id = request.args.get('category')
    conn = get_db()
    cur = conn.cursor()

    base_query = '''
        SELECT a.id, a.name, a.display_name, a.plant,
               COALESCE(c.name, 'Uncategorized') as category_name,
               COALESCE(p.category_id, 0) as category_id,
               (SELECT COUNT(*) FROM variants WHERE asset_type_id = a.id) as variant_count,
               (SELECT COUNT(*) FROM failure_modes WHERE asset_type_id = a.id) as fm_count,
               (SELECT COUNT(*) FROM failure_effects WHERE asset_type_id = a.id) as fe_count,
               (SELECT COUNT(*) FROM failure_causes WHERE asset_type_id = a.id) as fc_count
        FROM asset_types a
        LEFT JOIN plant_areas p ON p.code = a.plant
        LEFT JOIN categories c ON c.id = p.category_id
    '''
    conditions = []
    params = []

    if plant:
        conditions.append('a.plant = %s')
        params.append(plant)
    if category_id:
        try:
            conditions.append('p.category_id = %s')
            params.append(int(category_id))
        except (ValueError, TypeError):
            return api_error('Invalid category_id', 400)

    where = (' WHERE ' + ' AND '.join(conditions)) if conditions else ''
    query = base_query + where + ' ORDER BY c.sort_order, a.plant, a.display_name'

    cur.execute(query, params)
    assets = dict_row(cur)
    cur.close()
    return api_success(assets)


@app.route('/api/asset-types/<int:asset_id>', methods=['GET'])
def get_asset_type(asset_id):
    conn = get_db()
    cur = conn.cursor()
    cur.execute('SELECT * FROM asset_types WHERE id = %s', (asset_id,))
    asset = dict_one(cur)
    if not asset:
        cur.close()
        return api_error('Asset type not found', 404)

    cur.execute('SELECT * FROM variants WHERE asset_type_id = %s ORDER BY name', (asset_id,))
    variants = dict_row(cur)
    cur.execute('SELECT * FROM failure_modes WHERE asset_type_id = %s ORDER BY description', (asset_id,))
    modes = dict_row(cur)
    cur.execute('SELECT * FROM failure_effects WHERE asset_type_id = %s ORDER BY description', (asset_id,))
    effects = dict_row(cur)
    cur.execute('SELECT * FROM failure_causes WHERE asset_type_id = %s ORDER BY description', (asset_id,))
    causes = dict_row(cur)
    cur.close()

    return api_success({
        'asset': asset,
        'variants': variants,
        'failure_modes': modes,
        'failure_effects': effects,
        'failure_causes': causes
    })


@app.route('/api/asset-types', methods=['POST'])
def create_asset_type():
    data = request.get_json()
    # Auto-generate internal name from display_name if not provided or empty
    if not (data.get('name') or '').strip() and data.get('display_name'):
        data['name'] = slugify(data['display_name'])
    cleaned, errors = validate_data('asset_types', data)
    if errors:
        return api_error('Validation failed', 400, errors)

    conn = get_db()
    cur = conn.cursor()
    try:
        cleaned['name'] = ensure_unique_asset_name(cur, cleaned['name'])
        cur.execute(
            'INSERT INTO asset_types (name, display_name, plant) VALUES (%s, %s, %s) RETURNING id',
            (cleaned['name'], cleaned['display_name'], cleaned['plant'])
        )
        asset_id = cur.fetchone()[0]
        cur.execute(
            'INSERT INTO variants (asset_type_id, name, criticality) VALUES (%s, %s, %s)',
            (asset_id, 'Default', 'Medium')
        )
        log_change(cur, 'asset_types', asset_id, 'CREATE', new_data=cleaned)
        conn.commit()
        cur.close()
        return api_success({'id': asset_id}, 201)
    except Exception as e:
        conn.rollback()
        cur.close()
        return api_error(str(e), 400)


@app.route('/api/asset-types/<int:asset_id>', methods=['PUT'])
def update_asset_type(asset_id):
    data = request.get_json()
    # Auto-generate internal name from display_name
    if data.get('display_name'):
        data['name'] = slugify(data['display_name'])
    cleaned, errors = validate_data('asset_types', data)
    if errors:
        return api_error('Validation failed', 400, errors)

    conn = get_db()
    cur = conn.cursor()
    cur.execute('SELECT * FROM asset_types WHERE id = %s', (asset_id,))
    old = dict_one(cur)
    if not old:
        cur.close()
        return api_error('Asset type not found', 404)

    cleaned['name'] = ensure_unique_asset_name(cur, cleaned['name'], exclude_id=asset_id)
    cur.execute('''
        UPDATE asset_types SET name = %s, display_name = %s, plant = %s, updated_at = NOW()
        WHERE id = %s
    ''', (cleaned['name'], cleaned['display_name'], cleaned['plant'], asset_id))
    log_change(cur, 'asset_types', asset_id, 'UPDATE', old_data=old, new_data=cleaned)
    conn.commit()
    cur.close()
    return api_success({'id': asset_id})


@app.route('/api/asset-types/<int:asset_id>', methods=['DELETE'])
def delete_asset_type(asset_id):
    conn = get_db()
    cur = conn.cursor()
    cur.execute('SELECT * FROM asset_types WHERE id = %s', (asset_id,))
    old = dict_one(cur)
    if not old:
        cur.close()
        return api_error('Asset type not found', 404)

    # Cascade delete
    cur.execute('SELECT id FROM variants WHERE asset_type_id = %s', (asset_id,))
    variants = cur.fetchall()
    for v in variants:
        cur.execute('SELECT id FROM tasks WHERE variant_id = %s', (v[0],))
        tasks = cur.fetchall()
        for t in tasks:
            cur.execute('DELETE FROM cause_task_link WHERE task_id = %s', (t[0],))
        cur.execute('DELETE FROM tasks WHERE variant_id = %s', (v[0],))
    cur.execute('DELETE FROM variants WHERE asset_type_id = %s', (asset_id,))
    cur.execute('DELETE FROM failure_modes WHERE asset_type_id = %s', (asset_id,))
    cur.execute('DELETE FROM failure_effects WHERE asset_type_id = %s', (asset_id,))
    cur.execute('DELETE FROM failure_causes WHERE asset_type_id = %s', (asset_id,))
    cur.execute('DELETE FROM asset_types WHERE id = %s', (asset_id,))
    log_change(cur, 'asset_types', asset_id, 'DELETE', old_data=old)
    conn.commit()
    cur.close()
    return api_success({'deleted': asset_id})


# =============================================================================
# VARIANTS
# =============================================================================

@app.route('/api/variants/<int:variant_id>', methods=['GET'])
def get_variant(variant_id):
    conn = get_db()
    cur = conn.cursor()
    cur.execute('SELECT * FROM variants WHERE id = %s', (variant_id,))
    variant = dict_one(cur)
    if not variant:
        cur.close()
        return api_error('Variant not found', 404)

    cur.execute('''
        SELECT t.*,
               (SELECT COUNT(*) FROM cause_task_link WHERE task_id = t.id) as cause_count,
               COALESCE(u.days, 0) * COALESCE(t.interval_value, 0) as sort_days
        FROM tasks t
        LEFT JOIN ref_uom u ON u.code = t.interval_uom
        WHERE t.variant_id = %s
        ORDER BY sort_days ASC, t.name
    ''', (variant_id,))
    tasks = dict_row(cur)
    cur.close()

    return api_success({
        'variant': variant,
        'tasks': tasks
    })


@app.route('/api/variants', methods=['POST'])
def create_variant():
    data = request.get_json()
    cleaned, errors = validate_data('variants', data)
    if errors:
        return api_error('Validation failed', 400, errors)

    asset_type_id = data.get('asset_type_id')
    if not asset_type_id:
        return api_error('Validation failed', 400, {'asset_type_id': 'Asset type is required'})

    conn = get_db()
    cur = conn.cursor()
    cur.execute(
        'INSERT INTO variants (asset_type_id, name, criticality, comment) VALUES (%s, %s, %s, %s) RETURNING id',
        (asset_type_id, cleaned['name'], cleaned.get('criticality'), cleaned.get('comment'))
    )
    vid = cur.fetchone()[0]
    log_change(cur, 'variants', vid, 'CREATE', new_data={**cleaned, 'asset_type_id': asset_type_id})
    conn.commit()
    cur.close()
    return api_success({'id': vid}, 201)


@app.route('/api/variants/<int:variant_id>', methods=['PUT'])
def update_variant(variant_id):
    data = request.get_json()
    cleaned, errors = validate_data('variants', data)
    if errors:
        return api_error('Validation failed', 400, errors)

    conn = get_db()
    cur = conn.cursor()
    cur.execute('SELECT * FROM variants WHERE id = %s', (variant_id,))
    old = dict_one(cur)
    if not old:
        cur.close()
        return api_error('Variant not found', 404)

    cur.execute('''
        UPDATE variants SET name = %s, criticality = %s, comment = %s, updated_at = NOW()
        WHERE id = %s
    ''', (cleaned['name'], cleaned.get('criticality'), cleaned.get('comment'), variant_id))
    log_change(cur, 'variants', variant_id, 'UPDATE', old_data=old, new_data=cleaned)
    conn.commit()
    cur.close()
    return api_success({'id': variant_id})


@app.route('/api/variants/<int:variant_id>', methods=['DELETE'])
def delete_variant(variant_id):
    conn = get_db()
    cur = conn.cursor()
    cur.execute('SELECT * FROM variants WHERE id = %s', (variant_id,))
    old = dict_one(cur)
    if not old:
        cur.close()
        return api_error('Variant not found', 404)

    cur.execute('SELECT id FROM tasks WHERE variant_id = %s', (variant_id,))
    tasks = cur.fetchall()
    for t in tasks:
        cur.execute('DELETE FROM cause_task_link WHERE task_id = %s', (t[0],))
    cur.execute('DELETE FROM tasks WHERE variant_id = %s', (variant_id,))
    cur.execute('DELETE FROM variants WHERE id = %s', (variant_id,))
    log_change(cur, 'variants', variant_id, 'DELETE', old_data=old)
    conn.commit()
    cur.close()
    return api_success({'deleted': variant_id})


# =============================================================================
# FAILURE MODES
# =============================================================================

@app.route('/api/failure-modes', methods=['POST'])
def create_failure_mode():
    data = request.get_json()
    cleaned, errors = validate_data('failure_modes', data)
    if errors:
        return api_error('Validation failed', 400, errors)

    asset_type_id = data.get('asset_type_id')
    if not asset_type_id:
        return api_error('Validation failed', 400, {'asset_type_id': 'Asset type is required'})

    conn = get_db()
    cur = conn.cursor()
    cur.execute(
        'INSERT INTO failure_modes (asset_type_id, description, comment, likelihood, is_dominant) VALUES (%s, %s, %s, %s, %s) RETURNING id',
        (asset_type_id, cleaned['description'], cleaned.get('comment'),
         cleaned.get('likelihood'), cleaned.get('is_dominant', False))
    )
    fid = cur.fetchone()[0]
    log_change(cur, 'failure_modes', fid, 'CREATE', new_data=cleaned)
    conn.commit()
    cur.close()
    return api_success({'id': fid}, 201)


@app.route('/api/failure-modes/<int:fm_id>', methods=['PUT'])
def update_failure_mode(fm_id):
    data = request.get_json()
    cleaned, errors = validate_data('failure_modes', data)
    if errors:
        return api_error('Validation failed', 400, errors)

    conn = get_db()
    cur = conn.cursor()
    cur.execute('SELECT * FROM failure_modes WHERE id = %s', (fm_id,))
    old = dict_one(cur)
    if not old:
        cur.close()
        return api_error('Failure mode not found', 404)

    cur.execute('''
        UPDATE failure_modes SET description = %s, comment = %s, likelihood = %s, is_dominant = %s,
        updated_at = NOW() WHERE id = %s
    ''', (cleaned['description'], cleaned.get('comment'), cleaned.get('likelihood'),
          cleaned.get('is_dominant', False), fm_id))
    log_change(cur, 'failure_modes', fm_id, 'UPDATE', old_data=old, new_data=cleaned)
    conn.commit()
    cur.close()
    return api_success({'id': fm_id})


@app.route('/api/failure-modes/<int:fm_id>', methods=['DELETE'])
def delete_failure_mode(fm_id):
    conn = get_db()
    cur = conn.cursor()
    cur.execute('SELECT * FROM failure_modes WHERE id = %s', (fm_id,))
    old = dict_one(cur)
    if not old:
        cur.close()
        return api_error('Failure mode not found', 404)

    cur.execute('DELETE FROM failure_modes WHERE id = %s', (fm_id,))
    log_change(cur, 'failure_modes', fm_id, 'DELETE', old_data=old)
    conn.commit()
    cur.close()
    return api_success({'deleted': fm_id})


# =============================================================================
# FAILURE EFFECTS
# =============================================================================

@app.route('/api/failure-effects', methods=['POST'])
def create_failure_effect():
    data = request.get_json()
    cleaned, errors = validate_data('failure_effects', data)
    if errors:
        return api_error('Validation failed', 400, errors)

    asset_type_id = data.get('asset_type_id')
    if not asset_type_id:
        return api_error('Validation failed', 400, {'asset_type_id': 'Asset type is required'})

    conn = get_db()
    cur = conn.cursor()
    cur.execute(
        'INSERT INTO failure_effects (asset_type_id, description, comment, consequence) VALUES (%s, %s, %s, %s) RETURNING id',
        (asset_type_id, cleaned['description'], cleaned.get('comment'), cleaned.get('consequence'))
    )
    fid = cur.fetchone()[0]
    log_change(cur, 'failure_effects', fid, 'CREATE', new_data=cleaned)
    conn.commit()
    cur.close()
    return api_success({'id': fid}, 201)


@app.route('/api/failure-effects/<int:fe_id>', methods=['PUT'])
def update_failure_effect(fe_id):
    data = request.get_json()
    cleaned, errors = validate_data('failure_effects', data)
    if errors:
        return api_error('Validation failed', 400, errors)

    conn = get_db()
    cur = conn.cursor()
    cur.execute('SELECT * FROM failure_effects WHERE id = %s', (fe_id,))
    old = dict_one(cur)
    if not old:
        cur.close()
        return api_error('Failure effect not found', 404)

    cur.execute('''
        UPDATE failure_effects SET description = %s, comment = %s, consequence = %s,
        updated_at = NOW() WHERE id = %s
    ''', (cleaned['description'], cleaned.get('comment'), cleaned.get('consequence'), fe_id))
    log_change(cur, 'failure_effects', fe_id, 'UPDATE', old_data=old, new_data=cleaned)
    conn.commit()
    cur.close()
    return api_success({'id': fe_id})


@app.route('/api/failure-effects/<int:fe_id>', methods=['DELETE'])
def delete_failure_effect(fe_id):
    conn = get_db()
    cur = conn.cursor()
    cur.execute('SELECT * FROM failure_effects WHERE id = %s', (fe_id,))
    old = dict_one(cur)
    if not old:
        cur.close()
        return api_error('Failure effect not found', 404)

    cur.execute('DELETE FROM failure_effects WHERE id = %s', (fe_id,))
    log_change(cur, 'failure_effects', fe_id, 'DELETE', old_data=old)
    conn.commit()
    cur.close()
    return api_success({'deleted': fe_id})


# =============================================================================
# FAILURE CAUSES
# =============================================================================

@app.route('/api/failure-causes', methods=['POST'])
def create_failure_cause():
    data = request.get_json()
    cleaned, errors = validate_data('failure_causes', data)
    if errors:
        return api_error('Validation failed', 400, errors)

    asset_type_id = data.get('asset_type_id')
    if not asset_type_id:
        return api_error('Validation failed', 400, {'asset_type_id': 'Asset type is required'})

    conn = get_db()
    cur = conn.cursor()
    cur.execute(
        'INSERT INTO failure_causes (asset_type_id, description, comment, detection) VALUES (%s, %s, %s, %s) RETURNING id',
        (asset_type_id, cleaned['description'], cleaned.get('comment'), cleaned.get('detection'))
    )
    fid = cur.fetchone()[0]
    log_change(cur, 'failure_causes', fid, 'CREATE', new_data=cleaned)
    conn.commit()
    cur.close()
    return api_success({'id': fid}, 201)


@app.route('/api/failure-causes/<int:fc_id>', methods=['PUT'])
def update_failure_cause(fc_id):
    data = request.get_json()
    cleaned, errors = validate_data('failure_causes', data)
    if errors:
        return api_error('Validation failed', 400, errors)

    conn = get_db()
    cur = conn.cursor()
    cur.execute('SELECT * FROM failure_causes WHERE id = %s', (fc_id,))
    old = dict_one(cur)
    if not old:
        cur.close()
        return api_error('Failure cause not found', 404)

    cur.execute('''
        UPDATE failure_causes SET description = %s, comment = %s, detection = %s,
        updated_at = NOW() WHERE id = %s
    ''', (cleaned['description'], cleaned.get('comment'), cleaned.get('detection'), fc_id))
    log_change(cur, 'failure_causes', fc_id, 'UPDATE', old_data=old, new_data=cleaned)
    conn.commit()
    cur.close()
    return api_success({'id': fc_id})


@app.route('/api/failure-causes/<int:fc_id>', methods=['DELETE'])
def delete_failure_cause(fc_id):
    conn = get_db()
    cur = conn.cursor()
    cur.execute('SELECT * FROM failure_causes WHERE id = %s', (fc_id,))
    old = dict_one(cur)
    if not old:
        cur.close()
        return api_error('Failure cause not found', 404)

    cur.execute('DELETE FROM cause_task_link WHERE cause_id = %s', (fc_id,))
    cur.execute('DELETE FROM failure_causes WHERE id = %s', (fc_id,))
    log_change(cur, 'failure_causes', fc_id, 'DELETE', old_data=old)
    conn.commit()
    cur.close()
    return api_success({'deleted': fc_id})


# =============================================================================
# TASKS
# =============================================================================

@app.route('/api/tasks', methods=['POST'])
def create_task():
    data = request.get_json()
    cleaned, errors = validate_data('tasks', data)
    if errors:
        return api_error('Validation failed', 400, errors)

    variant_id = data.get('variant_id')
    if not variant_id:
        return api_error('Validation failed', 400, {'variant_id': 'Variant is required'})

    conn = get_db()
    cur = conn.cursor()
    cur.execute('''
        INSERT INTO tasks (variant_id, name, action_type, shutdown_required,
                          interval_value, interval_uom, is_statutory, is_active, main_craft, comment)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING id
    ''', (variant_id, cleaned['name'], cleaned.get('action_type'), cleaned.get('shutdown_required'),
          cleaned.get('interval_value'), cleaned.get('interval_uom'),
          cleaned.get('is_statutory', False), cleaned.get('is_active', False),
          cleaned.get('main_craft'), cleaned.get('comment')))
    tid = cur.fetchone()[0]
    log_change(cur, 'tasks', tid, 'CREATE', new_data=cleaned)
    conn.commit()
    cur.close()
    return api_success({'id': tid}, 201)


@app.route('/api/tasks/<int:task_id>', methods=['PUT'])
def update_task(task_id):
    data = request.get_json()
    cleaned, errors = validate_data('tasks', data)
    if errors:
        return api_error('Validation failed', 400, errors)

    conn = get_db()
    cur = conn.cursor()
    cur.execute('SELECT * FROM tasks WHERE id = %s', (task_id,))
    old = dict_one(cur)
    if not old:
        cur.close()
        return api_error('Task not found', 404)

    cur.execute('''
        UPDATE tasks SET name = %s, action_type = %s, shutdown_required = %s,
        interval_value = %s, interval_uom = %s, is_statutory = %s, is_active = %s,
        main_craft = %s, comment = %s, updated_at = NOW()
        WHERE id = %s
    ''', (cleaned['name'], cleaned.get('action_type'), cleaned.get('shutdown_required'),
          cleaned.get('interval_value'), cleaned.get('interval_uom'),
          cleaned.get('is_statutory', False), cleaned.get('is_active', False),
          cleaned.get('main_craft'), cleaned.get('comment'), task_id))
    log_change(cur, 'tasks', task_id, 'UPDATE', old_data=old, new_data=cleaned)
    conn.commit()
    cur.close()
    return api_success({'id': task_id})


@app.route('/api/tasks/<int:task_id>', methods=['DELETE'])
def delete_task(task_id):
    conn = get_db()
    cur = conn.cursor()
    cur.execute('SELECT * FROM tasks WHERE id = %s', (task_id,))
    old = dict_one(cur)
    if not old:
        cur.close()
        return api_error('Task not found', 404)

    cur.execute('DELETE FROM cause_task_link WHERE task_id = %s', (task_id,))
    cur.execute('DELETE FROM tasks WHERE id = %s', (task_id,))
    log_change(cur, 'tasks', task_id, 'DELETE', old_data=old)
    conn.commit()
    cur.close()
    return api_success({'deleted': task_id})


@app.route('/api/tasks/<int:task_id>/causes', methods=['GET'])
def get_task_causes(task_id):
    conn = get_db()
    cur = conn.cursor()
    cur.execute('''
        SELECT fc.*, ctl.id as link_id
        FROM failure_causes fc
        JOIN cause_task_link ctl ON ctl.cause_id = fc.id
        WHERE ctl.task_id = %s
        ORDER BY fc.description
    ''', (task_id,))
    causes = dict_row(cur)
    cur.close()
    return api_success(causes)


# =============================================================================
# CAUSE-TASK LINKS
# =============================================================================

@app.route('/api/causes/<int:cause_id>/tasks', methods=['GET'])
def get_cause_tasks(cause_id):
    conn = get_db()
    cur = conn.cursor()
    cur.execute('''
        SELECT t.*, ctl.id as link_id, v.name as variant_name
        FROM tasks t
        JOIN cause_task_link ctl ON ctl.task_id = t.id
        JOIN variants v ON v.id = t.variant_id
        WHERE ctl.cause_id = %s
        ORDER BY t.name
    ''', (cause_id,))
    tasks = dict_row(cur)
    cur.close()
    return api_success(tasks)


@app.route('/api/cause-task-matrix/<int:asset_id>', methods=['GET'])
def get_cause_task_matrix(asset_id):
    conn = get_db()
    cur = conn.cursor()
    cur.execute(
        'SELECT * FROM failure_causes WHERE asset_type_id = %s ORDER BY description',
        (asset_id,)
    )
    causes = dict_row(cur)

    cur.execute(
        'SELECT * FROM variants WHERE asset_type_id = %s ORDER BY name',
        (asset_id,)
    )
    variants = dict_row(cur)

    variant_ids = [v['id'] for v in variants]
    tasks = []
    if variant_ids:
        cur.execute('''
            SELECT t.*, v.name as variant_name,
                   COALESCE(u.days, 0) * COALESCE(t.interval_value, 0) as sort_days
            FROM tasks t
            JOIN variants v ON v.id = t.variant_id
            LEFT JOIN ref_uom u ON u.code = t.interval_uom
            WHERE t.variant_id = ANY(%s)
            ORDER BY v.name, sort_days ASC, t.name
        ''', (variant_ids,))
        tasks = dict_row(cur)

    cur.execute('''
        SELECT ctl.* FROM cause_task_link ctl
        JOIN failure_causes fc ON fc.id = ctl.cause_id
        WHERE fc.asset_type_id = %s
    ''', (asset_id,))
    links = dict_row(cur)

    cur.close()
    return api_success({
        'causes': causes,
        'tasks': tasks,
        'links': links
    })


@app.route('/api/cause-task-link', methods=['POST'])
def create_cause_task_link():
    data = request.get_json()
    cause_id = data.get('cause_id')
    task_id = data.get('task_id')
    if not cause_id or not task_id:
        return api_error('Both cause_id and task_id are required', 400)

    conn = get_db()
    cur = conn.cursor()
    try:
        cur.execute(
            'INSERT INTO cause_task_link (cause_id, task_id) VALUES (%s, %s) RETURNING id',
            (cause_id, task_id)
        )
        link_id = cur.fetchone()[0]
        log_change(cur, 'cause_task_link', link_id, 'CREATE',
                   new_data={'cause_id': cause_id, 'task_id': task_id})
        conn.commit()
        cur.close()
        return api_success({'id': link_id}, 201)
    except psycopg2.IntegrityError:
        conn.rollback()
        cur.close()
        return api_error('Link already exists', 400)


@app.route('/api/cause-task-link/<int:link_id>', methods=['DELETE'])
def delete_cause_task_link(link_id):
    conn = get_db()
    cur = conn.cursor()
    cur.execute('SELECT * FROM cause_task_link WHERE id = %s', (link_id,))
    old = dict_one(cur)
    if not old:
        cur.close()
        return api_error('Link not found', 404)

    cur.execute('DELETE FROM cause_task_link WHERE id = %s', (link_id,))
    log_change(cur, 'cause_task_link', link_id, 'DELETE', old_data=old)
    conn.commit()
    cur.close()
    return api_success({'deleted': link_id})


@app.route('/api/cause-task-link/by-pair', methods=['DELETE'])
def delete_cause_task_link_by_pair():
    cause_id = request.args.get('cause_id')
    task_id = request.args.get('task_id')
    if not cause_id or not task_id:
        return api_error('Both cause_id and task_id are required', 400)

    conn = get_db()
    cur = conn.cursor()
    cur.execute(
        'SELECT * FROM cause_task_link WHERE cause_id = %s AND task_id = %s',
        (cause_id, task_id)
    )
    link = dict_one(cur)
    if not link:
        cur.close()
        return api_error('Link not found', 404)

    cur.execute('DELETE FROM cause_task_link WHERE cause_id = %s AND task_id = %s', (cause_id, task_id))
    log_change(cur, 'cause_task_link', link['id'], 'DELETE', old_data=link)
    conn.commit()
    cur.close()
    return api_success({'deleted': True})


# =============================================================================
# COPY VARIANT
# =============================================================================

@app.route('/api/variants/<int:variant_id>/copy', methods=['POST'])
def copy_variant(variant_id):
    """Copy a variant (and its tasks/links) to the same or different asset type."""
    data = request.get_json()
    new_name = (data.get('new_name') or '').strip()
    target_asset_type_id = data.get('target_asset_type_id')
    create_new_asset = data.get('create_new_asset', False)
    new_asset_data = data.get('new_asset_data')

    if not new_name:
        return api_error('Validation failed', 400, {'new_name': 'Variant name is required'})

    conn = get_db()
    cur = conn.cursor()
    try:
        # 1. Fetch source variant
        cur.execute('SELECT * FROM variants WHERE id = %s', (variant_id,))
        source_variant = dict_one(cur)
        if not source_variant:
            cur.close()
            return api_error('Source variant not found', 404)

        source_asset_id = source_variant['asset_type_id']

        # 2. Handle create-new-asset-type option
        if create_new_asset and new_asset_data:
            na_display = (new_asset_data.get('display_name') or '').strip()
            na_plant = (new_asset_data.get('plant') or '').strip()
            if not na_display or not na_plant:
                cur.close()
                return api_error('New asset type requires display_name and plant', 400)
            na_name = (new_asset_data.get('name') or '').strip() or slugify(na_display)
            na_name = ensure_unique_asset_name(cur, na_name)
            cur.execute(
                'INSERT INTO asset_types (name, display_name, plant) VALUES (%s, %s, %s) RETURNING id',
                (na_name, na_display, na_plant)
            )
            target_asset_type_id = cur.fetchone()[0]
            log_change(cur, 'asset_types', target_asset_type_id, 'CREATE',
                       new_data={'name': na_name, 'display_name': na_display, 'plant': na_plant,
                                 'created_via': 'COPY_VARIANT'})

        # Determine destination asset type
        if not target_asset_type_id:
            target_asset_type_id = source_asset_id

        cross_asset = (int(target_asset_type_id) != int(source_asset_id))

        # Validate target asset type exists (if not just created)
        if not create_new_asset and cross_asset:
            cur.execute('SELECT id FROM asset_types WHERE id = %s', (target_asset_type_id,))
            if not cur.fetchone():
                cur.close()
                return api_error('Target asset type not found', 404)

        # 3. Fetch source tasks
        cur.execute('SELECT * FROM tasks WHERE variant_id = %s', (variant_id,))
        source_tasks = dict_row(cur)

        # 4. Fetch cause-task links for those tasks
        source_task_ids = [t['id'] for t in source_tasks]
        source_links = []
        if source_task_ids:
            cur.execute('SELECT * FROM cause_task_link WHERE task_id = ANY(%s)', (source_task_ids,))
            source_links = dict_row(cur)

        # 5. If cross-asset, copy FMECA data
        cause_id_map = {}
        fm_count = 0
        fe_count = 0
        fc_count = 0
        if cross_asset:
            # Copy failure modes
            cur.execute('SELECT * FROM failure_modes WHERE asset_type_id = %s', (source_asset_id,))
            for fm in dict_row(cur):
                cur.execute('''
                    INSERT INTO failure_modes (asset_type_id, description, comment, is_dominant, likelihood, is_approved)
                    VALUES (%s, %s, %s, %s, %s, FALSE) RETURNING id
                ''', (target_asset_type_id, fm['description'], fm['comment'],
                      fm['is_dominant'], fm['likelihood']))
                cur.fetchone()
                fm_count += 1

            # Copy failure effects
            cur.execute('SELECT * FROM failure_effects WHERE asset_type_id = %s', (source_asset_id,))
            for fe in dict_row(cur):
                cur.execute('''
                    INSERT INTO failure_effects (asset_type_id, description, comment, consequence, is_approved)
                    VALUES (%s, %s, %s, %s, FALSE) RETURNING id
                ''', (target_asset_type_id, fe['description'], fe['comment'], fe['consequence']))
                cur.fetchone()
                fe_count += 1

            # Copy failure causes (need ID mapping for links)
            cur.execute('SELECT * FROM failure_causes WHERE asset_type_id = %s', (source_asset_id,))
            for fc in dict_row(cur):
                cur.execute('''
                    INSERT INTO failure_causes (asset_type_id, description, comment, detection, is_approved)
                    VALUES (%s, %s, %s, %s, FALSE) RETURNING id
                ''', (target_asset_type_id, fc['description'], fc['comment'], fc['detection']))
                new_fc_id = cur.fetchone()[0]
                cause_id_map[fc['id']] = new_fc_id
                fc_count += 1

        # 6. Insert new variant
        cur.execute('''
            INSERT INTO variants (asset_type_id, name, criticality, comment, is_approved)
            VALUES (%s, %s, %s, %s, FALSE) RETURNING id
        ''', (target_asset_type_id, new_name, source_variant['criticality'],
              source_variant['comment']))
        new_variant_id = cur.fetchone()[0]

        # 7. Copy tasks
        task_id_map = {}
        for t in source_tasks:
            cur.execute('''
                INSERT INTO tasks (variant_id, name, action_type, shutdown_required,
                                  interval_value, interval_uom, is_statutory, is_active,
                                  main_craft, comment)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING id
            ''', (new_variant_id, t['name'], t['action_type'], t['shutdown_required'],
                  t['interval_value'], t['interval_uom'], t['is_statutory'], t['is_active'],
                  t['main_craft'], t['comment']))
            task_id_map[t['id']] = cur.fetchone()[0]

        # 8. Copy cause-task links
        links_count = 0
        for link in source_links:
            if cross_asset:
                new_cause_id = cause_id_map.get(link['cause_id'])
                new_task_id = task_id_map.get(link['task_id'])
            else:
                new_cause_id = link['cause_id']
                new_task_id = task_id_map.get(link['task_id'])

            if new_cause_id and new_task_id:
                try:
                    cur.execute('SAVEPOINT link_save')
                    cur.execute(
                        'INSERT INTO cause_task_link (cause_id, task_id) VALUES (%s, %s)',
                        (new_cause_id, new_task_id)
                    )
                    links_count += 1
                except psycopg2.IntegrityError:
                    cur.execute('ROLLBACK TO SAVEPOINT link_save')

        # 9. Log
        log_change(cur, 'variants', new_variant_id, 'COPY_VARIANT', new_data={
            'source_variant_id': variant_id,
            'source_asset_type_id': source_asset_id,
            'target_asset_type_id': target_asset_type_id,
            'cross_asset': cross_asset,
            'tasks_copied': len(task_id_map),
            'links_copied': links_count,
            'fm_copied': fm_count,
            'fe_copied': fe_count,
            'fc_copied': fc_count
        })
        conn.commit()
        cur.close()

        return api_success({
            'new_variant_id': new_variant_id,
            'target_asset_type_id': target_asset_type_id,
            'tasks_copied': len(task_id_map),
            'links_copied': links_count,
            'fm_copied': fm_count,
            'fe_copied': fe_count,
            'fc_copied': fc_count,
            'cross_asset': cross_asset
        }, 201)

    except Exception as e:
        conn.rollback()
        cur.close()
        return api_error(f'Copy failed: {str(e)}', 500)


# =============================================================================
# CLONE ASSET TYPE
# =============================================================================

@app.route('/api/asset-types/<int:asset_id>/clone', methods=['POST'])
def clone_asset_type(asset_id):
    """Clone an entire asset type with all its data."""
    data = request.get_json()
    new_display_name = (data.get('new_display_name') or '').strip()
    new_name = (data.get('new_name') or '').strip()
    target_plant = (data.get('target_plant') or '').strip()

    # Auto-generate internal name from display name if not provided
    if not new_name and new_display_name:
        new_name = slugify(new_display_name)

    if not new_display_name or not target_plant:
        errors = {}
        if not new_display_name:
            errors['new_display_name'] = 'Display name is required'
        if not target_plant:
            errors['target_plant'] = 'Plant area is required'
        return api_error('Validation failed', 400, errors)

    conn = get_db()
    cur = conn.cursor()
    try:
        # 1. Fetch source asset type
        cur.execute('SELECT * FROM asset_types WHERE id = %s', (asset_id,))
        source_asset = dict_one(cur)
        if not source_asset:
            cur.close()
            return api_error('Source asset type not found', 404)

        # 2. Insert new asset type (ensure unique internal name)
        new_name = ensure_unique_asset_name(cur, new_name)
        cur.execute(
            'INSERT INTO asset_types (name, display_name, plant) VALUES (%s, %s, %s) RETURNING id',
            (new_name, new_display_name, target_plant)
        )
        new_asset_id = cur.fetchone()[0]

        # 3. Copy failure modes
        cur.execute('SELECT * FROM failure_modes WHERE asset_type_id = %s', (asset_id,))
        fm_count = 0
        for fm in dict_row(cur):
            cur.execute('''
                INSERT INTO failure_modes (asset_type_id, description, comment, is_dominant, likelihood, is_approved)
                VALUES (%s, %s, %s, %s, %s, FALSE) RETURNING id
            ''', (new_asset_id, fm['description'], fm['comment'],
                  fm['is_dominant'], fm['likelihood']))
            cur.fetchone()
            fm_count += 1

        # 4. Copy failure effects
        cur.execute('SELECT * FROM failure_effects WHERE asset_type_id = %s', (asset_id,))
        fe_count = 0
        for fe in dict_row(cur):
            cur.execute('''
                INSERT INTO failure_effects (asset_type_id, description, comment, consequence, is_approved)
                VALUES (%s, %s, %s, %s, FALSE) RETURNING id
            ''', (new_asset_id, fe['description'], fe['comment'], fe['consequence']))
            cur.fetchone()
            fe_count += 1

        # 5. Copy failure causes (with ID mapping)
        cause_id_map = {}
        cur.execute('SELECT * FROM failure_causes WHERE asset_type_id = %s', (asset_id,))
        fc_count = 0
        for fc in dict_row(cur):
            cur.execute('''
                INSERT INTO failure_causes (asset_type_id, description, comment, detection, is_approved)
                VALUES (%s, %s, %s, %s, FALSE) RETURNING id
            ''', (new_asset_id, fc['description'], fc['comment'], fc['detection']))
            cause_id_map[fc['id']] = cur.fetchone()[0]
            fc_count += 1

        # 6. Copy variants and their tasks
        cur.execute('SELECT * FROM variants WHERE asset_type_id = %s', (asset_id,))
        source_variants = dict_row(cur)
        variant_count = 0
        task_count = 0
        task_id_map = {}

        for sv in source_variants:
            cur.execute('''
                INSERT INTO variants (asset_type_id, name, criticality, comment, is_approved)
                VALUES (%s, %s, %s, %s, FALSE) RETURNING id
            ''', (new_asset_id, sv['name'], sv['criticality'], sv['comment']))
            new_variant_id = cur.fetchone()[0]
            variant_count += 1

            # Copy tasks for this variant
            cur.execute('SELECT * FROM tasks WHERE variant_id = %s', (sv['id'],))
            for t in dict_row(cur):
                cur.execute('''
                    INSERT INTO tasks (variant_id, name, action_type, shutdown_required,
                                      interval_value, interval_uom, is_statutory, is_active,
                                      main_craft, comment)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING id
                ''', (new_variant_id, t['name'], t['action_type'], t['shutdown_required'],
                      t['interval_value'], t['interval_uom'], t['is_statutory'], t['is_active'],
                      t['main_craft'], t['comment']))
                task_id_map[t['id']] = cur.fetchone()[0]
                task_count += 1

        # 7. Copy cause-task links using remapped IDs
        links_count = 0
        if task_id_map and cause_id_map:
            old_task_ids = list(task_id_map.keys())
            cur.execute('SELECT * FROM cause_task_link WHERE task_id = ANY(%s)', (old_task_ids,))
            for link in dict_row(cur):
                new_cause_id = cause_id_map.get(link['cause_id'])
                new_task_id = task_id_map.get(link['task_id'])
                if new_cause_id and new_task_id:
                    try:
                        cur.execute('SAVEPOINT link_save')
                        cur.execute(
                            'INSERT INTO cause_task_link (cause_id, task_id) VALUES (%s, %s)',
                            (new_cause_id, new_task_id)
                        )
                        links_count += 1
                    except psycopg2.IntegrityError:
                        cur.execute('ROLLBACK TO SAVEPOINT link_save')

        # 8. Log
        log_change(cur, 'asset_types', new_asset_id, 'CLONE_ASSET_TYPE', new_data={
            'source_asset_type_id': asset_id,
            'new_name': new_name,
            'new_display_name': new_display_name,
            'target_plant': target_plant,
            'variants_copied': variant_count,
            'tasks_copied': task_count,
            'links_copied': links_count,
            'fm_copied': fm_count,
            'fe_copied': fe_count,
            'fc_copied': fc_count
        })
        conn.commit()
        cur.close()

        return api_success({
            'new_asset_type_id': new_asset_id,
            'variants_copied': variant_count,
            'tasks_copied': task_count,
            'links_copied': links_count,
            'fm_copied': fm_count,
            'fe_copied': fe_count,
            'fc_copied': fc_count
        }, 201)

    except Exception as e:
        conn.rollback()
        cur.close()
        return api_error(f'Clone failed: {str(e)}', 500)


# =============================================================================
# STATISTICS & SEARCH
# =============================================================================

@app.route('/api/stats', methods=['GET'])
def get_stats():
    conn = get_db()
    cur = conn.cursor()

    cur.execute('SELECT COUNT(*) FROM asset_types')
    asset_types = cur.fetchone()[0]
    cur.execute('SELECT COUNT(*) FROM variants')
    variants_count = cur.fetchone()[0]
    cur.execute('SELECT COUNT(*) FROM failure_modes')
    fm_count = cur.fetchone()[0]
    cur.execute('SELECT COUNT(*) FROM failure_effects')
    fe_count = cur.fetchone()[0]
    cur.execute('SELECT COUNT(*) FROM failure_causes')
    fc_count = cur.fetchone()[0]
    cur.execute('SELECT COUNT(*) FROM tasks')
    tasks_count = cur.fetchone()[0]
    cur.execute('SELECT COUNT(*) FROM cause_task_link')
    links_count = cur.fetchone()[0]

    cur.execute('SELECT plant as name, COUNT(*) as count FROM asset_types GROUP BY plant ORDER BY plant')
    by_plant = dict_row(cur)
    cur.execute('''SELECT COALESCE(action_type, 'Unassigned') as name, COUNT(*) as count
                   FROM tasks GROUP BY action_type ORDER BY count DESC''')
    by_action = dict_row(cur)
    cur.execute('''SELECT COALESCE(consequence, 'Unassigned') as name, COUNT(*) as count
                   FROM failure_effects GROUP BY consequence ORDER BY count DESC''')
    by_consequence = dict_row(cur)
    cur.execute('''SELECT COALESCE(likelihood, 'Unassigned') as name, COUNT(*) as count
                   FROM failure_modes GROUP BY likelihood ORDER BY count DESC''')
    by_likelihood = dict_row(cur)

    cur.close()

    return api_success({
        'asset_types': asset_types,
        'variants': variants_count,
        'failure_modes': fm_count,
        'failure_effects': fe_count,
        'failure_causes': fc_count,
        'tasks': tasks_count,
        'cause_task_links': links_count,
        'by_plant': by_plant,
        'by_action_type': by_action,
        'by_consequence': by_consequence,
        'by_likelihood': by_likelihood
    })


@app.route('/api/stats/completion', methods=['GET'])
def get_completion_stats():
    conn = get_db()
    cur = conn.cursor()

    cur.execute('SELECT COUNT(*) FROM failure_modes')
    total_fm = cur.fetchone()[0]
    cur.execute("SELECT COUNT(*) FROM failure_modes WHERE likelihood IS NOT NULL AND likelihood != ''")
    fm_with_likelihood = cur.fetchone()[0]

    cur.execute('SELECT COUNT(*) FROM failure_effects')
    total_fe = cur.fetchone()[0]
    cur.execute("SELECT COUNT(*) FROM failure_effects WHERE consequence IS NOT NULL AND consequence != ''")
    fe_with_consequence = cur.fetchone()[0]

    cur.execute('SELECT COUNT(*) FROM failure_causes')
    total_fc = cur.fetchone()[0]
    cur.execute("SELECT COUNT(*) FROM failure_causes WHERE detection IS NOT NULL AND detection != ''")
    fc_with_detection = cur.fetchone()[0]
    cur.execute('SELECT COUNT(DISTINCT cause_id) FROM cause_task_link')
    fc_with_links = cur.fetchone()[0]

    cur.execute('SELECT COUNT(*) FROM tasks')
    total_tasks = cur.fetchone()[0]
    cur.execute('SELECT COUNT(DISTINCT task_id) FROM cause_task_link')
    tasks_with_links = cur.fetchone()[0]

    cur.execute("SELECT COUNT(*) FROM failure_modes WHERE comment IS NOT NULL AND comment != ''")
    fm_with_comment = cur.fetchone()[0]
    cur.execute("SELECT COUNT(*) FROM failure_effects WHERE comment IS NOT NULL AND comment != ''")
    fe_with_comment = cur.fetchone()[0]
    cur.execute("SELECT COUNT(*) FROM failure_causes WHERE comment IS NOT NULL AND comment != ''")
    fc_with_comment = cur.fetchone()[0]

    cur.close()
    return api_success({
        'failure_modes': {
            'total': total_fm,
            'with_likelihood': fm_with_likelihood,
            'with_comment': fm_with_comment,
            'pct_likelihood': round(fm_with_likelihood / total_fm * 100, 1) if total_fm else 0,
            'pct_comment': round(fm_with_comment / total_fm * 100, 1) if total_fm else 0
        },
        'failure_effects': {
            'total': total_fe,
            'with_consequence': fe_with_consequence,
            'with_comment': fe_with_comment,
            'pct_consequence': round(fe_with_consequence / total_fe * 100, 1) if total_fe else 0,
            'pct_comment': round(fe_with_comment / total_fe * 100, 1) if total_fe else 0
        },
        'failure_causes': {
            'total': total_fc,
            'with_detection': fc_with_detection,
            'with_comment': fc_with_comment,
            'with_links': fc_with_links,
            'pct_detection': round(fc_with_detection / total_fc * 100, 1) if total_fc else 0,
            'pct_comment': round(fc_with_comment / total_fc * 100, 1) if total_fc else 0,
            'pct_linked': round(fc_with_links / total_fc * 100, 1) if total_fc else 0
        },
        'tasks': {
            'total': total_tasks,
            'with_links': tasks_with_links,
            'pct_linked': round(tasks_with_links / total_tasks * 100, 1) if total_tasks else 0
        }
    })


@app.route('/api/search', methods=['GET'])
def search():
    query = request.args.get('q', '').strip()
    if len(query) < 2:
        return api_success({'asset_types': [], 'failure_modes': [], 'failure_effects': [],
                            'failure_causes': [], 'tasks': [], 'variants': []})

    like = f'%{query}%'
    conn = get_db()
    cur = conn.cursor()

    cur.execute('''
        SELECT id, name, display_name, plant, 'asset_type' as type
        FROM asset_types WHERE name ILIKE %s OR display_name ILIKE %s
        LIMIT 20
    ''', (like, like))
    asset_types = dict_row(cur)

    cur.execute('''
        SELECT fm.id, fm.description, fm.comment, fm.likelihood, fm.asset_type_id,
               a.display_name as asset_name, a.plant, 'failure_mode' as type
        FROM failure_modes fm
        JOIN asset_types a ON a.id = fm.asset_type_id
        WHERE fm.description ILIKE %s OR fm.comment ILIKE %s
        LIMIT 20
    ''', (like, like))
    failure_modes = dict_row(cur)

    cur.execute('''
        SELECT fe.id, fe.description, fe.comment, fe.consequence, fe.asset_type_id,
               a.display_name as asset_name, a.plant, 'failure_effect' as type
        FROM failure_effects fe
        JOIN asset_types a ON a.id = fe.asset_type_id
        WHERE fe.description ILIKE %s OR fe.comment ILIKE %s
        LIMIT 20
    ''', (like, like))
    failure_effects = dict_row(cur)

    cur.execute('''
        SELECT fc.id, fc.description, fc.comment, fc.detection, fc.asset_type_id,
               a.display_name as asset_name, a.plant, 'failure_cause' as type
        FROM failure_causes fc
        JOIN asset_types a ON a.id = fc.asset_type_id
        WHERE fc.description ILIKE %s OR fc.comment ILIKE %s
        LIMIT 20
    ''', (like, like))
    failure_causes = dict_row(cur)

    cur.execute('''
        SELECT t.id, t.name, t.action_type, t.main_craft, t.variant_id,
               v.asset_type_id, a.display_name as asset_name, a.plant,
               v.name as variant_name, 'task' as type
        FROM tasks t
        JOIN variants v ON v.id = t.variant_id
        JOIN asset_types a ON a.id = v.asset_type_id
        WHERE t.name ILIKE %s OR t.comment ILIKE %s
        LIMIT 20
    ''', (like, like))
    tasks_results = dict_row(cur)

    cur.execute('''
        SELECT v.id, v.name, v.criticality, v.asset_type_id,
               a.display_name as asset_name, a.plant, 'variant' as type
        FROM variants v
        JOIN asset_types a ON a.id = v.asset_type_id
        WHERE v.name ILIKE %s OR v.comment ILIKE %s
        LIMIT 20
    ''', (like, like))
    variants_results = dict_row(cur)

    cur.close()
    return api_success({
        'asset_types': asset_types,
        'failure_modes': failure_modes,
        'failure_effects': failure_effects,
        'failure_causes': failure_causes,
        'tasks': tasks_results,
        'variants': variants_results
    })


# =============================================================================
# REFERENCE DATA CRUD
# =============================================================================

@app.route('/api/ref/action-types', methods=['GET'])
def get_action_types():
    conn = get_db()
    cur = conn.cursor()
    cur.execute('SELECT id, name FROM ref_action_types ORDER BY name')
    items = dict_row(cur)
    cur.close()
    return api_success(items)


@app.route('/api/ref/action-types', methods=['POST'])
def create_action_type():
    data = request.get_json()
    cleaned, errors = validate_data('ref_action_types', data)
    if errors:
        return api_error('Validation failed', 400, errors)

    conn = get_db()
    cur = conn.cursor()
    try:
        cur.execute('INSERT INTO ref_action_types (name) VALUES (%s) RETURNING id', (cleaned['name'],))
        new_id = cur.fetchone()[0]
        log_change(cur, 'ref_action_types', new_id, 'CREATE', new_data=cleaned)
        conn.commit()
        cur.close()
        return api_success({'id': new_id}, 201)
    except psycopg2.IntegrityError:
        conn.rollback()
        cur.close()
        return api_error('Action type already exists', 400, {'name': 'This name is already in use'})


@app.route('/api/ref/action-types/<int:item_id>', methods=['PUT'])
def update_action_type(item_id):
    data = request.get_json()
    cleaned, errors = validate_data('ref_action_types', data)
    if errors:
        return api_error('Validation failed', 400, errors)

    conn = get_db()
    cur = conn.cursor()
    cur.execute('SELECT * FROM ref_action_types WHERE id = %s', (item_id,))
    old = dict_one(cur)
    if not old:
        cur.close()
        return api_error('Action type not found', 404)

    cur.execute('UPDATE tasks SET action_type = %s WHERE action_type = %s', (cleaned['name'], old['name']))
    cur.execute('UPDATE ref_action_types SET name = %s WHERE id = %s', (cleaned['name'], item_id))
    log_change(cur, 'ref_action_types', item_id, 'UPDATE', old_data=old, new_data=cleaned)
    conn.commit()
    cur.close()
    return api_success({'id': item_id})


@app.route('/api/ref/action-types/<int:item_id>', methods=['DELETE'])
def delete_action_type(item_id):
    conn = get_db()
    cur = conn.cursor()
    cur.execute('SELECT * FROM ref_action_types WHERE id = %s', (item_id,))
    old = dict_one(cur)
    if not old:
        cur.close()
        return api_error('Action type not found', 404)

    cur.execute('SELECT COUNT(*) FROM tasks WHERE action_type = %s', (old['name'],))
    in_use = cur.fetchone()[0]
    if in_use > 0:
        cur.close()
        return api_error(f'Cannot delete: {in_use} task(s) use this action type', 400)

    cur.execute('DELETE FROM ref_action_types WHERE id = %s', (item_id,))
    log_change(cur, 'ref_action_types', item_id, 'DELETE', old_data=old)
    conn.commit()
    cur.close()
    return api_success({'deleted': item_id})


@app.route('/api/ref/uom', methods=['GET'])
def get_uoms():
    conn = get_db()
    cur = conn.cursor()
    cur.execute('SELECT id, code, days FROM ref_uom ORDER BY days')
    items = dict_row(cur)
    cur.close()
    return api_success(items)


@app.route('/api/ref/uom', methods=['POST'])
def create_uom():
    data = request.get_json()
    cleaned, errors = validate_data('ref_uom', data)
    if errors:
        return api_error('Validation failed', 400, errors)

    conn = get_db()
    cur = conn.cursor()
    try:
        cur.execute('INSERT INTO ref_uom (code, days) VALUES (%s, %s) RETURNING id', (cleaned['code'], cleaned['days']))
        new_id = cur.fetchone()[0]
        log_change(cur, 'ref_uom', new_id, 'CREATE', new_data=cleaned)
        conn.commit()
        cur.close()
        return api_success({'id': new_id}, 201)
    except psycopg2.IntegrityError:
        conn.rollback()
        cur.close()
        return api_error('UoM code already exists', 400, {'code': 'This code is already in use'})


@app.route('/api/ref/uom/<int:item_id>', methods=['PUT'])
def update_uom(item_id):
    data = request.get_json()
    cleaned, errors = validate_data('ref_uom', data)
    if errors:
        return api_error('Validation failed', 400, errors)

    conn = get_db()
    cur = conn.cursor()
    cur.execute('SELECT * FROM ref_uom WHERE id = %s', (item_id,))
    old = dict_one(cur)
    if not old:
        cur.close()
        return api_error('UoM not found', 404)

    cur.execute('UPDATE tasks SET interval_uom = %s WHERE interval_uom = %s', (cleaned['code'], old['code']))
    cur.execute('UPDATE ref_uom SET code = %s, days = %s WHERE id = %s', (cleaned['code'], cleaned['days'], item_id))
    log_change(cur, 'ref_uom', item_id, 'UPDATE', old_data=old, new_data=cleaned)
    conn.commit()
    cur.close()
    return api_success({'id': item_id})


@app.route('/api/ref/uom/<int:item_id>', methods=['DELETE'])
def delete_uom(item_id):
    conn = get_db()
    cur = conn.cursor()
    cur.execute('SELECT * FROM ref_uom WHERE id = %s', (item_id,))
    old = dict_one(cur)
    if not old:
        cur.close()
        return api_error('UoM not found', 404)

    cur.execute('SELECT COUNT(*) FROM tasks WHERE interval_uom = %s', (old['code'],))
    in_use = cur.fetchone()[0]
    if in_use > 0:
        cur.close()
        return api_error(f'Cannot delete: {in_use} task(s) use this UoM', 400)

    cur.execute('DELETE FROM ref_uom WHERE id = %s', (item_id,))
    log_change(cur, 'ref_uom', item_id, 'DELETE', old_data=old)
    conn.commit()
    cur.close()
    return api_success({'deleted': item_id})


@app.route('/api/ref/fmeca-values', methods=['GET'])
def get_fmeca_values():
    conn = get_db()
    cur = conn.cursor()
    cur.execute('SELECT id, type, rank, description, explanation FROM ref_fmeca_values ORDER BY type, rank DESC')
    items = dict_row(cur)
    cur.close()

    type_to_category = {'Occurrence': 'likelihood', 'Severity': 'consequence', 'Detectability': 'detection'}
    result = {}
    for item in items:
        cat = type_to_category.get(item['type'], item['type'])
        if cat not in result:
            result[cat] = []
        result[cat].append({
            'id': item['id'],
            'category': cat,
            'value': item['description'],
            'explanation': item['explanation'],
            'rank': item['rank']
        })
    return api_success(result)


@app.route('/api/ref/colors', methods=['GET'])
def get_colors():
    conn = get_db()
    cur = conn.cursor()
    cur.execute('SELECT * FROM ref_colors ORDER BY category, sort_order')
    items = dict_row(cur)
    cur.close()

    if not items:
        result = {}
        for category, colors in DEFAULT_COLORS.items():
            result[category] = [{'category': category, 'value': v, 'color': c, 'sort_order': i}
                                for i, (v, c) in enumerate(colors)]
        return api_success(result)

    result = {}
    for item in items:
        cat = item['category']
        if cat not in result:
            result[cat] = []
        result[cat].append(item)
    return api_success(result)


@app.route('/api/ref/colors', methods=['PUT'])
def update_colors():
    data = request.get_json()
    category = (data.get('category') or '').strip()
    value = (data.get('value') or '').strip()
    color = (data.get('color') or '').strip()

    if not all([category, value, color]):
        return api_error('Category, value, and color are required', 400)

    conn = get_db()
    cur = conn.cursor()
    cur.execute('SELECT * FROM ref_colors WHERE category = %s AND value = %s', (category, value))
    existing = cur.fetchone()
    if existing:
        cur.execute('UPDATE ref_colors SET color = %s WHERE category = %s AND value = %s',
                     (color, category, value))
    else:
        cur.execute('INSERT INTO ref_colors (category, value, color) VALUES (%s, %s, %s)',
                     (category, value, color))
    conn.commit()
    cur.close()
    return api_success({'category': category, 'value': value, 'color': color})


# =============================================================================
# AUDIT LOG
# =============================================================================

@app.route('/api/change-log', methods=['GET'])
def get_change_log():
    try:
        page = int(request.args.get('page', 1))
        limit = min(int(request.args.get('limit', 50)), 200)
    except (ValueError, TypeError):
        return api_error('Invalid pagination parameters', 400)
    table_filter = request.args.get('table')
    offset = (page - 1) * limit

    conn = get_db()
    cur = conn.cursor()
    where = ''
    params = []
    if table_filter:
        where = 'WHERE table_name = %s'
        params = [table_filter]

    cur.execute(f'SELECT COUNT(*) FROM change_log {where}', params)
    total = cur.fetchone()[0]
    cur.execute(f'''
        SELECT * FROM change_log {where}
        ORDER BY timestamp DESC
        LIMIT %s OFFSET %s
    ''', params + [limit, offset])
    logs = dict_row(cur)
    cur.close()

    return api_success({
        'logs': logs,
        'total': total,
        'page': page,
        'pages': (total + limit - 1) // limit
    })


# =============================================================================
# BULK OPERATIONS
# =============================================================================

@app.route('/api/bulk/delete', methods=['POST'])
def bulk_delete():
    data = request.get_json()
    item_type = data.get('type')
    ids = data.get('ids', [])

    if not item_type or not ids:
        return api_error('Type and ids are required', 400)

    table_map = {
        'failure_modes': 'failure_modes',
        'failure_effects': 'failure_effects',
        'failure_causes': 'failure_causes',
        'tasks': 'tasks',
        'variants': 'variants'
    }

    table = table_map.get(item_type)
    if not table:
        return api_error('Invalid type', 400)

    conn = get_db()
    cur = conn.cursor()
    deleted = 0
    for item_id in ids:
        cur.execute(f'SELECT * FROM {table} WHERE id = %s', (item_id,))
        old = dict_one(cur)
        if old:
            if table == 'failure_causes':
                cur.execute('DELETE FROM cause_task_link WHERE cause_id = %s', (item_id,))
            elif table == 'tasks':
                cur.execute('DELETE FROM cause_task_link WHERE task_id = %s', (item_id,))
            elif table == 'variants':
                cur.execute('SELECT id FROM tasks WHERE variant_id = %s', (item_id,))
                tasks = cur.fetchall()
                for t in tasks:
                    cur.execute('DELETE FROM cause_task_link WHERE task_id = %s', (t[0],))
                cur.execute('DELETE FROM tasks WHERE variant_id = %s', (item_id,))

            cur.execute(f'DELETE FROM {table} WHERE id = %s', (item_id,))
            log_change(cur, table, item_id, 'DELETE', old_data=old)
            deleted += 1

    conn.commit()
    cur.close()
    return api_success({'deleted': deleted})


# =============================================================================
# APPROVAL SYSTEM
# =============================================================================

@app.route('/api/approve/<item_type>/<int:item_id>', methods=['PUT'])
def toggle_approval(item_type, item_id):
    table_map = {
        'failure_mode': 'failure_modes',
        'failure_effect': 'failure_effects',
        'failure_cause': 'failure_causes',
        'variant': 'variants'
    }
    table = table_map.get(item_type)
    if not table:
        return api_error('Invalid type', 400)

    data = request.get_json()
    is_approved = True if data.get('is_approved') else False

    conn = get_db()
    cur = conn.cursor()
    cur.execute(f'SELECT * FROM {table} WHERE id = %s', (item_id,))
    old = dict_one(cur)
    if not old:
        cur.close()
        return api_error('Item not found', 404)

    cur.execute(f'UPDATE {table} SET is_approved = %s, updated_at = NOW() WHERE id = %s',
                 (is_approved, item_id))
    log_change(cur, table, item_id, 'UPDATE',
               old_data={'is_approved': old.get('is_approved', False)},
               new_data={'is_approved': is_approved})
    conn.commit()
    cur.close()
    return api_success({'id': item_id, 'is_approved': is_approved})


@app.route('/api/approve-all/<int:asset_id>', methods=['PUT'])
def approve_all_fmeca(asset_id):
    """Approve or revoke all FM, FE, FC for an asset type."""
    data = request.get_json()
    is_approved = True if data.get('is_approved') else False

    conn = get_db()
    cur = conn.cursor()
    cur.execute('SELECT id FROM asset_types WHERE id = %s', (asset_id,))
    if not cur.fetchone():
        cur.close()
        return api_error('Asset type not found', 404)

    tables = ['failure_modes', 'failure_effects', 'failure_causes']
    total = 0
    for table in tables:
        cur.execute(f'UPDATE {table} SET is_approved = %s, updated_at = NOW() WHERE asset_type_id = %s',
                     (is_approved, asset_id))
        total += cur.rowcount

    log_change(cur, 'asset_types', asset_id, 'UPDATE',
               new_data={'action': 'approve_all', 'is_approved': is_approved, 'items_affected': total})
    conn.commit()
    cur.close()
    return api_success({'asset_id': asset_id, 'is_approved': is_approved, 'items_updated': total})


# =============================================================================
# EXPORT & IMPORT
# =============================================================================

@app.route('/api/export/excel', methods=['GET'])
def export_excel():
    try:
        from openpyxl import Workbook
        from openpyxl.styles import Font, PatternFill, Border, Side
    except ImportError:
        return api_error('openpyxl is not installed', 500)

    conn = get_db()
    cur = conn.cursor()
    wb = Workbook()

    header_font = Font(bold=True, color='FFFFFF', size=11)
    header_fill = PatternFill('solid', fgColor='1e3a5f')
    thin_border = Border(
        left=Side('thin'), right=Side('thin'),
        top=Side('thin'), bottom=Side('thin')
    )

    # Sheet 1: Asset Types
    ws = wb.active
    ws.title = 'Asset Types'
    headers = ['ID', 'Plant Code', 'Asset Name', 'Display Name', 'Variants', 'Failure Modes', 'Failure Effects', 'Failure Causes']
    for col, h in enumerate(headers, 1):
        cell = ws.cell(row=1, column=col, value=h)
        cell.font = header_font
        cell.fill = header_fill
        cell.border = thin_border

    cur.execute('''
        SELECT a.*,
               (SELECT COUNT(*) FROM variants WHERE asset_type_id = a.id) as vc,
               (SELECT COUNT(*) FROM failure_modes WHERE asset_type_id = a.id) as fmc,
               (SELECT COUNT(*) FROM failure_effects WHERE asset_type_id = a.id) as fec,
               (SELECT COUNT(*) FROM failure_causes WHERE asset_type_id = a.id) as fcc
        FROM asset_types a ORDER BY a.plant, a.display_name
    ''')
    assets = dict_row(cur)

    for row, a in enumerate(assets, 2):
        vals = [a['id'], a['plant'], a['name'], a['display_name'], a['vc'], a['fmc'], a['fec'], a['fcc']]
        for col, v in enumerate(vals, 1):
            cell = ws.cell(row=row, column=col, value=v)
            cell.border = thin_border

    # Sheet 2: FMECA Data
    ws2 = wb.create_sheet('FMECA')
    headers2 = ['Asset Type', 'Plant', 'Type', 'Description', 'Comment', 'Rating', 'Rating Value']
    for col, h in enumerate(headers2, 1):
        cell = ws2.cell(row=1, column=col, value=h)
        cell.font = header_font
        cell.fill = header_fill
        cell.border = thin_border

    row_num = 2
    fm_fill = PatternFill('solid', fgColor='DBEAFE')
    fe_fill = PatternFill('solid', fgColor='DCFCE7')
    fc_fill = PatternFill('solid', fgColor='FEF3C7')

    for asset in assets:
        aid = asset['id']
        cur.execute('SELECT * FROM failure_modes WHERE asset_type_id = %s', (aid,))
        modes = dict_row(cur)
        for m in modes:
            vals = [asset['display_name'], asset['plant'], 'Failure Mode', m['description'],
                    m['comment'], 'Likelihood', m['likelihood']]
            for col, v in enumerate(vals, 1):
                cell = ws2.cell(row=row_num, column=col, value=v)
                cell.fill = fm_fill
                cell.border = thin_border
            row_num += 1

        cur.execute('SELECT * FROM failure_effects WHERE asset_type_id = %s', (aid,))
        effects = dict_row(cur)
        for e in effects:
            vals = [asset['display_name'], asset['plant'], 'Failure Effect', e['description'],
                    e['comment'], 'Consequence', e['consequence']]
            for col, v in enumerate(vals, 1):
                cell = ws2.cell(row=row_num, column=col, value=v)
                cell.fill = fe_fill
                cell.border = thin_border
            row_num += 1

        cur.execute('SELECT * FROM failure_causes WHERE asset_type_id = %s', (aid,))
        causes = dict_row(cur)
        for c in causes:
            vals = [asset['display_name'], asset['plant'], 'Failure Cause', c['description'],
                    c['comment'], 'Detection', c['detection']]
            for col, v in enumerate(vals, 1):
                cell = ws2.cell(row=row_num, column=col, value=v)
                cell.fill = fc_fill
                cell.border = thin_border
            row_num += 1

    # Sheet 3: Tasks
    ws3 = wb.create_sheet('Tasks')
    headers3 = ['Asset Type', 'Plant', 'Variant', 'Task Name', 'Action Type', 'Shutdown',
                'Interval', 'UoM', 'Statutory', 'Active', 'Main Craft', 'Comment']
    for col, h in enumerate(headers3, 1):
        cell = ws3.cell(row=1, column=col, value=h)
        cell.font = header_font
        cell.fill = header_fill
        cell.border = thin_border

    cur.execute('''
        SELECT t.*, v.name as variant_name, a.display_name as asset_name, a.plant
        FROM tasks t
        JOIN variants v ON v.id = t.variant_id
        JOIN asset_types a ON a.id = v.asset_type_id
        ORDER BY a.plant, a.display_name, v.name, t.name
    ''')
    tasks_data = dict_row(cur)

    for row, t in enumerate(tasks_data, 2):
        vals = [t['asset_name'], t['plant'], t['variant_name'], t['name'], t['action_type'],
                t['shutdown_required'], t['interval_value'], t['interval_uom'],
                'Yes' if t['is_statutory'] else 'No', 'Yes' if t['is_active'] else 'No',
                t['main_craft'], t['comment']]
        for col, v in enumerate(vals, 1):
            cell = ws3.cell(row=row, column=col, value=v)
            cell.border = thin_border

    # Sheet 4: Cause-Task Links
    ws4 = wb.create_sheet('Cause-Task Links')
    headers4 = ['Asset Type', 'Plant', 'Cause Description', 'Detection', 'Task Name', 'Variant', 'Action Type']
    for col, h in enumerate(headers4, 1):
        cell = ws4.cell(row=1, column=col, value=h)
        cell.font = header_font
        cell.fill = header_fill
        cell.border = thin_border

    cur.execute('''
        SELECT fc.description as cause_desc, fc.detection,
               t.name as task_name, t.action_type,
               v.name as variant_name, a.display_name as asset_name, a.plant
        FROM cause_task_link ctl
        JOIN failure_causes fc ON fc.id = ctl.cause_id
        JOIN tasks t ON t.id = ctl.task_id
        JOIN variants v ON v.id = t.variant_id
        JOIN asset_types a ON a.id = fc.asset_type_id
        ORDER BY a.plant, a.display_name, fc.description
    ''')
    links_data = dict_row(cur)

    for row, l in enumerate(links_data, 2):
        vals = [l['asset_name'], l['plant'], l['cause_desc'], l['detection'],
                l['task_name'], l['variant_name'], l['action_type']]
        for col, v in enumerate(vals, 1):
            cell = ws4.cell(row=row, column=col, value=v)
            cell.border = thin_border

    for ws_item in [ws, ws2, ws3, ws4]:
        for col in ws_item.columns:
            max_len = max(len(str(cell.value or '')) for cell in col)
            ws_item.column_dimensions[col[0].column_letter].width = min(max_len + 2, 50)

    cur.close()

    output = BytesIO()
    wb.save(output)
    output.seek(0)

    filename = f'FMECA_Export_{datetime.now().strftime("%Y%m%d_%H%M%S")}.xlsx'
    return send_file(output, as_attachment=True, download_name=filename,
                     mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet')


@app.route('/api/export/csv', methods=['GET'])
def export_csv():
    conn = get_db()
    cur = conn.cursor()
    output = StringIO()
    writer = csv.writer(output)

    writer.writerow(['Plant', 'Asset Type', 'Variant', 'FM Description', 'FM Likelihood',
                     'FE Description', 'FE Consequence', 'FC Description', 'FC Detection',
                     'Task Name', 'Action Type', 'Interval', 'UoM', 'Main Craft', 'Shutdown'])

    cur.execute('SELECT * FROM asset_types ORDER BY plant, display_name')
    assets = dict_row(cur)
    for asset in assets:
        aid = asset['id']
        cur.execute('SELECT description, likelihood FROM failure_modes WHERE asset_type_id = %s', (aid,))
        modes = dict_row(cur)
        cur.execute('SELECT description, consequence FROM failure_effects WHERE asset_type_id = %s', (aid,))
        effects = dict_row(cur)
        cur.execute('SELECT description, detection FROM failure_causes WHERE asset_type_id = %s', (aid,))
        causes = dict_row(cur)
        cur.execute('''
            SELECT t.name, t.action_type, t.interval_value, t.interval_uom, t.main_craft, t.shutdown_required
            FROM tasks t JOIN variants v ON v.id = t.variant_id
            WHERE v.asset_type_id = %s
        ''', (aid,))
        tasks_rows = dict_row(cur)
        cur.execute('SELECT name FROM variants WHERE asset_type_id = %s', (aid,))
        variants = dict_row(cur)

        max_rows = max(len(modes), len(effects), len(causes), len(tasks_rows), 1)
        for i in range(max_rows):
            fm_desc = modes[i]['description'] if i < len(modes) else ''
            fm_like = modes[i]['likelihood'] if i < len(modes) else ''
            fe_desc = effects[i]['description'] if i < len(effects) else ''
            fe_cons = effects[i]['consequence'] if i < len(effects) else ''
            fc_desc = causes[i]['description'] if i < len(causes) else ''
            fc_det = causes[i]['detection'] if i < len(causes) else ''
            t_name = tasks_rows[i]['name'] if i < len(tasks_rows) else ''
            t_act = tasks_rows[i]['action_type'] if i < len(tasks_rows) else ''
            t_int = tasks_rows[i]['interval_value'] if i < len(tasks_rows) else ''
            t_uom = tasks_rows[i]['interval_uom'] if i < len(tasks_rows) else ''
            t_craft = tasks_rows[i]['main_craft'] if i < len(tasks_rows) else ''
            t_shut = tasks_rows[i]['shutdown_required'] if i < len(tasks_rows) else ''
            v_name = variants[0]['name'] if variants else ''

            writer.writerow([asset['plant'], asset['display_name'], v_name,
                             fm_desc, fm_like, fe_desc, fe_cons, fc_desc, fc_det,
                             t_name, t_act, t_int, t_uom, t_craft, t_shut])

    cur.close()
    output.seek(0)
    filename = f'FMECA_Export_{datetime.now().strftime("%Y%m%d_%H%M%S")}.csv'
    return send_file(BytesIO(output.getvalue().encode('utf-8-sig')), as_attachment=True,
                     download_name=filename, mimetype='text/csv')


@app.route('/api/export/json', methods=['GET'])
def export_json():
    conn = get_db()
    cur = conn.cursor()
    tables = ['categories', 'plant_areas', 'asset_types', 'variants', 'failure_modes', 'failure_effects',
              'failure_causes', 'tasks', 'cause_task_link', 'ref_action_types', 'ref_uom',
              'ref_colors', 'ref_fmeca_values']

    backup = {'version': '5.0', 'exported_at': datetime.now().isoformat(), 'tables': {}}
    for table in tables:
        try:
            cur.execute(f'SELECT * FROM {table}')
            backup['tables'][table] = dict_row(cur)
        except Exception:
            conn.rollback()
            backup['tables'][table] = []

    cur.close()
    output = BytesIO(json.dumps(backup, indent=2, default=str).encode('utf-8'))
    filename = f'FMECA_Backup_{datetime.now().strftime("%Y%m%d_%H%M%S")}.json'
    return send_file(output, as_attachment=True, download_name=filename, mimetype='application/json')


@app.route('/api/import/json', methods=['POST'])
def import_json():
    if 'file' not in request.files:
        return api_error('No file uploaded', 400)

    file = request.files['file']
    if not file.filename.endswith('.json'):
        return api_error('File must be a JSON file', 400)

    try:
        data = json.loads(file.read().decode('utf-8'))
    except (json.JSONDecodeError, UnicodeDecodeError):
        return api_error('Invalid JSON file', 400)

    if 'tables' not in data:
        return api_error('Invalid backup format: missing tables key', 400)

    conn = get_db()
    cur = conn.cursor()
    try:
        table_order = ['categories', 'plant_areas', 'asset_types', 'variants', 'failure_modes',
                       'failure_effects', 'failure_causes', 'tasks', 'cause_task_link',
                       'ref_action_types', 'ref_uom', 'ref_colors', 'ref_fmeca_values']

        # Clear existing data in reverse order
        for table in reversed(table_order):
            cur.execute(f'DELETE FROM {table}')

        # Allowed columns per table (from schema)
        allowed_columns = {
            'categories': {'id', 'name', 'sort_order', 'created_at', 'updated_at'},
            'plant_areas': {'code', 'name', 'category_id', 'created_at', 'updated_at'},
            'asset_types': {'id', 'name', 'display_name', 'plant', 'created_at', 'updated_at'},
            'variants': {'id', 'asset_type_id', 'name', 'criticality', 'comment', 'is_approved', 'created_at', 'updated_at'},
            'failure_modes': {'id', 'asset_type_id', 'description', 'comment', 'is_dominant', 'likelihood', 'is_approved', 'created_at', 'updated_at'},
            'failure_effects': {'id', 'asset_type_id', 'description', 'comment', 'consequence', 'is_approved', 'created_at', 'updated_at'},
            'failure_causes': {'id', 'asset_type_id', 'description', 'comment', 'detection', 'is_approved', 'created_at', 'updated_at'},
            'tasks': {'id', 'variant_id', 'name', 'action_type', 'shutdown_required', 'interval_value', 'interval_uom', 'is_statutory', 'is_active', 'main_craft', 'comment', 'created_at', 'updated_at'},
            'cause_task_link': {'id', 'cause_id', 'task_id', 'created_at'},
            'ref_action_types': {'id', 'name', 'sort_order', 'created_at'},
            'ref_uom': {'id', 'code', 'days', 'sort_order', 'created_at'},
            'ref_colors': {'id', 'category', 'value', 'color', 'sort_order'},
            'ref_fmeca_values': {'id', 'type', 'rank', 'description', 'explanation'},
        }

        # Insert data
        for table in table_order:
            rows = data['tables'].get(table, [])
            if not rows:
                continue
            columns = list(rows[0].keys())
            # Validate column names against schema to prevent SQL injection
            valid_cols = allowed_columns.get(table, set())
            columns = [c for c in columns if c in valid_cols]
            if not columns:
                continue
            placeholders = ','.join(['%s'] * len(columns))
            col_names = ','.join(columns)
            for row in rows:
                values = [row.get(c) for c in columns]
                cur.execute(f'INSERT INTO {table} ({col_names}) VALUES ({placeholders})', values)

        # Reset sequences after import
        for table in table_order:
            if table != 'plant_areas':  # plant_areas uses text PK
                cur.execute(f"SELECT setval(pg_get_serial_sequence('{table}', 'id'), COALESCE(MAX(id), 1)) FROM {table}")

        log_change(cur, 'system', None, 'IMPORT',
                   new_data={'source': file.filename, 'tables': list(data['tables'].keys())})
        conn.commit()
        cur.close()
        return api_success({'message': 'Database restored successfully', 'tables': len(data['tables'])})
    except Exception as e:
        conn.rollback()
        cur.close()
        return api_error(f'Import failed: {str(e)}', 500)


# =============================================================================
# ERROR HANDLERS
# =============================================================================

@app.errorhandler(404)
def not_found(e):
    return api_error('Resource not found', 404)


@app.errorhandler(500)
def server_error(e):
    return api_error('Internal server error', 500)


# =============================================================================
# STARTUP
# =============================================================================

def assign_default_categories():
    """Assign existing plant areas to Lithium Processing category if unassigned."""
    conn = get_db_direct()
    cur = conn.cursor()
    try:
        cur.execute("SELECT id FROM categories WHERE name = 'Lithium Processing'")
        lithium_cat = cur.fetchone()
        if lithium_cat:
            cur.execute("UPDATE plant_areas SET category_id = %s WHERE category_id IS NULL",
                         (lithium_cat[0],))
            conn.commit()
    except Exception:
        conn.rollback()
    cur.close()
    conn.close()


def kill_port(port=5000):
    """Kill any existing process on the specified port."""
    import subprocess
    try:
        result = subprocess.run(
            f'netstat -ano | findstr :{port}',
            capture_output=True, text=True, shell=True
        )
        for line in result.stdout.strip().split('\n'):
            if f':{port}' in line and 'LISTENING' in line:
                pid = line.strip().split()[-1]
                subprocess.run(f'taskkill /F /PID {pid}', shell=True,
                             capture_output=True)
                print(f"  Killed existing process on port {port} (PID {pid})")
    except Exception:
        pass


if __name__ == '__main__':
    import webbrowser

    print("\n" + "=" * 60)
    print("  FMECA Tool v5 - Crystalise Asset Management")
    print("=" * 60)

    # Kill any existing server on port 5000
    kill_port(5000)

    # Initialize database
    init_db()
    assign_default_categories()

    print(f"  Database: {DB_HOST}:{DB_PORT}/{DB_NAME}")
    print(f"  URL: http://127.0.0.1:5000")
    print("=" * 60 + "\n")

    # Open browser after a short delay
    import threading
    threading.Timer(1.5, lambda: webbrowser.open('http://127.0.0.1:5000')).start()

    # Run Flask (blocking)
    app.run(debug=False, host='127.0.0.1', port=5000)
