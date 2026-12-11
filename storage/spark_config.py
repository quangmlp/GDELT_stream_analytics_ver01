"""Narrow deployment knobs; analytical/catalog/identity settings are not overridable."""
import json
import os
from pathlib import Path
import re

PORTS={'spark.driver.port','spark.blockManager.port','spark.executor.port'}
COUNTS={'spark.executor.cores','spark.cores.max','spark.sql.shuffle.partitions'}
MEMORY={'spark.driver.memory','spark.executor.memory'}
BOOLS={'spark.ui.enabled','spark.authenticate','spark.network.crypto.enabled','spark.network.crypto.saslFallback'}
ALLOWED=PORTS|COUNTS|MEMORY|BOOLS|{'spark.driver.host','spark.driver.bindAddress',
    'spark.network.crypto.authEngineVersion','spark.network.crypto.cipher','spark.executorEnv.PYTHONPATH'}


def options():
    path=os.environ.get('GDELT_SPARK_CONF_FILE')
    result=json.loads(Path(path).read_text()) if path else {}
    if not isinstance(result,dict) or set(result)-ALLOWED:
        raise ValueError('Unsupported deployment Spark option; catalog/identity/analytics are protected')
    result={k:str(v).lower() if isinstance(v,bool) else str(v) for k,v in result.items()}
    for key,value in result.items():
        if '\n' in value or '\r' in value:raise ValueError('Single-line Spark options required')
        if key in PORTS and (not value.isdecimal() or not 1024<=int(value)<=65535):raise ValueError('Invalid Spark port')
        if key in COUNTS and (not value.isdecimal() or int(value)<1):raise ValueError('Positive Spark count required')
        if key in MEMORY and not re.fullmatch('[1-9][0-9]*[mMgG]',value):raise ValueError('Invalid Spark memory')
        if key in BOOLS and value not in ('true','false'):raise ValueError('Invalid Spark boolean')
    secret_path=os.environ.get('GDELT_SPARK_AUTH_SECRET_FILE')
    if secret_path:
        secret=Path(secret_path).read_text().removesuffix('\n')
        if not re.fullmatch('[A-Za-z0-9_-]{32,256}',secret):raise ValueError('Spark secret requires 32-256 alphanumeric, underscore or hyphen characters')
        result['spark.authenticate.secret']=secret
    if os.environ.get('GDELT_DEPLOYMENT')=='1':
        required={'spark.authenticate':'true','spark.network.crypto.enabled':'true',
                  'spark.network.crypto.saslFallback':'false','spark.network.crypto.authEngineVersion':'2'}
        if any(result.get(k)!=v for k,v in required.items()) or not result.get('spark.authenticate.secret'):
            raise ValueError('Deployment Spark requires authenticated encrypted RPC without SASL fallback')
    return result
