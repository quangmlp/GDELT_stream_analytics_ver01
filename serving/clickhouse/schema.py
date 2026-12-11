"""Lossless typed Gold projection and explicit publication-selection views."""
from dataclasses import replace
import os
from storage.gold import SCHEMAS
from .client import Client


def columns(name):
    types={'STRING':'String','INT':'Int32','BIGINT':'Int64','DOUBLE':'Float64',
           'BOOLEAN':'Bool','TIMESTAMP':"DateTime64(6, 'UTC')",'ARRAY<STRING>':'Array(String)',
           'ARRAY<TIMESTAMP>':"Array(DateTime64(6, 'UTC'))"}
    result=[]
    for field in SCHEMAS[name].strip().split(','):
        key,kind=field.strip().split()
        result.append((key,types[kind] if kind.startswith('ARRAY') else 'Nullable('+types[kind]+')'))
    return result


def initialize(settings):
    admin=Client(replace(settings,database='default'))
    admin.execute('CREATE DATABASE IF NOT EXISTS '+settings.database)
    c=Client(settings)
    for name in SCHEMAS:
        fields=', '.join('`'+k+'` '+v for k,v in columns(name))
        c.execute(f'CREATE TABLE IF NOT EXISTS {name} (scope String, publication_id String, row_key String, {fields}) '
                  'ENGINE=ReplacingMergeTree ORDER BY (scope,publication_id,row_key)')
    c.execute('''CREATE TABLE IF NOT EXISTS activations (
      scope String, publication_id String, sequence UInt64, source_generation String,
      manifest_sha256 String, as_of String, ends Array(String), accepted_at String,
      exported_at String, input_json String) ENGINE=ReplacingMergeTree ORDER BY (scope,sequence)''')
    c.execute('''CREATE TABLE IF NOT EXISTS status (
      scope String, revision UInt64, accepted_generation String, pending_correction Bool,
      checked_at String, state String) ENGINE=ReplacingMergeTree(revision) ORDER BY scope''')
    c.execute('''CREATE OR REPLACE VIEW active_releases DEFINER=CURRENT_USER SQL SECURITY DEFINER AS SELECT * FROM activations FINAL
      WHERE (scope,sequence) IN (SELECT scope,max(sequence) FROM activations GROUP BY scope)''')
    c.execute('CREATE OR REPLACE VIEW serving_status DEFINER=CURRENT_USER SQL SECURITY DEFINER AS SELECT * FROM status FINAL')
    c.execute('CREATE OR REPLACE VIEW activations_for_dashboard DEFINER=CURRENT_USER SQL SECURITY DEFINER AS SELECT * FROM activations FINAL')
    for name in SCHEMAS:
        c.execute(f'''CREATE OR REPLACE VIEW released_{name} DEFINER=CURRENT_USER SQL SECURITY DEFINER AS SELECT * FROM {name} FINAL
          WHERE (scope,publication_id) IN (SELECT scope,publication_id FROM activations FINAL)''')
        c.execute(f'''CREATE OR REPLACE VIEW active_{name} DEFINER=CURRENT_USER SQL SECURITY DEFINER AS SELECT * FROM {name} FINAL
          WHERE (scope,publication_id) IN (SELECT scope,publication_id FROM active_releases)''')
    # Local service identities: only publisher inserts, only provisioner performs DDL.
    for user,key in [('m07_publisher','M07_PUBLISHER_PASSWORD'),('m08_reader','M07_READER_PASSWORD')]:
        secret=os.environ.get(key)
        if not secret:raise ValueError(key+' required to provision local serving roles')
        c.execute('CREATE USER IF NOT EXISTS '+user+' IDENTIFIED WITH sha256_password BY {secret:String}',params={'secret':secret})
    for table in (*SCHEMAS,'activations','status'):
        c.execute(f'GRANT SELECT,INSERT ON {settings.database}.{table} TO m07_publisher')
    for view in ('active_releases','serving_status','activations_for_dashboard',*('released_'+n for n in SCHEMAS),*('active_'+n for n in SCHEMAS)):
        c.execute(f'GRANT SELECT ON {settings.database}.{view} TO m08_reader,m07_publisher')
    c.execute("ALTER USER m08_reader SETTINGS readonly=1, max_execution_time=30 CHANGEABLE_IN_READONLY, "
              "limit=1000000 MAX 1000000 CHANGEABLE_IN_READONLY, "
              "date_time_input_format='best_effort', output_format_json_quote_64bit_integers=0")
