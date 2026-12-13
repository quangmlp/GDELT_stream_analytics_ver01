"""Small synchronous HTTP client; no additional Python dependency."""
import base64
import json
from urllib.request import Request,urlopen
from urllib.parse import urlencode
from urllib.error import HTTPError,URLError


class Unavailable(RuntimeError):
    pass


class Client:
    def __init__(self,settings):
        self.settings=settings

    def execute(self,sql,rows=None,params=None,*,binary=None,block_rows=500):
        query={'database':self.settings.database,**{'param_'+k:str(v) for k,v in (params or {}).items()}}
        if self.settings.user!='m08_reader':
            query.update(date_time_input_format='best_effort',output_format_json_quote_64bit_integers=0,
                         max_threads=1,max_block_size=1024)
        if (rows is not None or binary is not None) and self.settings.user=='m07_publisher':
            # Course-sized synchronous inserts must not allocate default large
            # input/squashing blocks inside the small local server budget.
            # One publisher insert forms one block, hence one part: with 500-row blocks a 1.21M-row generation made
            # ~5,900 parts and continuous merges exhausted a 1 GiB server (local profile, 2026-12-11).
            query.update(max_insert_threads=1,input_format_parallel_parsing=0,
                         max_insert_block_size=block_rows,min_insert_block_size_rows=block_rows,
                         min_insert_block_size_bytes=1048576)
        body=sql if rows is None else sql+' FORMAT JSONEachRow\n'+'\n'.join(json.dumps(r,allow_nan=False,ensure_ascii=False) for r in rows)
        auth=base64.b64encode((self.settings.user+':'+self.settings.password).encode()).decode()
        payload=body.encode() if binary is None else sql.encode()+b'\n'+binary
        request=Request(self.settings.url+'/?'+urlencode(query),payload,
                        {'Authorization':'Basic '+auth,'Content-Type':'text/plain; charset=utf-8'})
        try:
            with urlopen(request,timeout=self.settings.timeout) as response:return response.read().decode()
        except HTTPError as exc:
            # SQL/settings/secrets are not echoed by this boundary.
            import re
            try:diagnostic=exc.read(8192).decode(errors='replace')
            finally:exc.close()
            code=re.search(r'Code: (\d+)',diagnostic)
            kind=re.findall(r'\(([A-Z_]+)\)',diagnostic)
            raise Unavailable('ClickHouse HTTP '+str(exc.code)+' / '+(code[1] if code else 'unknown')+
                              ' '+(kind[-1] if kind else '')) from None
        except (URLError,TimeoutError,OSError) as exc:
            raise Unavailable('ClickHouse unavailable: '+type(exc).__name__) from None

    def query(self,sql,params=None):
        result=json.loads(self.execute(sql+' FORMAT JSON',params=params))
        # JSON writes integral-valued Float64 as e.g. 0; restore the declared
        # SQL type before canonical projection hashing.
        floating=[f['name'] for f in result['meta'] if 'Float' in f['type']]
        for row in result['data']:
            for key in floating:
                if row[key] is not None:row[key]=float(row[key])
        return result['data']

    def stream(self,sql,params=None):
        """Yield rows one at a time (no full response body): JSONCompactEachRowWithNamesAndTypes read line by line,
        with the same Float restoration as query(), so canonical row hashes are identical to the buffered path."""
        query={'database':self.settings.database,**{'param_'+k:str(v) for k,v in (params or {}).items()}}
        if self.settings.user!='m08_reader':
            query.update(date_time_input_format='best_effort',output_format_json_quote_64bit_integers=0,
                         max_threads=1,max_block_size=1024)
        auth=base64.b64encode((self.settings.user+':'+self.settings.password).encode()).decode()
        request=Request(self.settings.url+'/?'+urlencode(query),(sql+' FORMAT JSONCompactEachRowWithNamesAndTypes').encode(),
                        {'Authorization':'Basic '+auth,'Content-Type':'text/plain; charset=utf-8'})
        try:
            response=urlopen(request,timeout=self.settings.timeout)
        except HTTPError as exc:
            import re
            try:diagnostic=exc.read(8192).decode(errors='replace')
            finally:exc.close()
            code=re.search(r'Code: (\d+)',diagnostic);kind=re.findall(r'\(([A-Z_]+)\)',diagnostic)
            raise Unavailable('ClickHouse HTTP '+str(exc.code)+' / '+(code[1] if code else 'unknown')+' '+(kind[-1] if kind else '')) from None
        except (URLError,TimeoutError,OSError) as exc:
            raise Unavailable('ClickHouse unavailable: '+type(exc).__name__) from None
        with response:
            try:
                header=response.readline()
                if not header.strip():return  # no rows and no header
                names=json.loads(header);types=json.loads(response.readline())
                floating=[i for i,t in enumerate(types) if 'Float' in t]
                for line in response:
                    if not line.strip():continue
                    # A server error after HTTP 200 arrives in the body: fail closed, never a short result.
                    if line.startswith(b'Code:') or b'DB::Exception' in line[:200]:
                        raise Unavailable('ClickHouse stream interrupted by a server exception')
                    values=json.loads(line)
                    if not isinstance(values,list) or len(values)!=len(names):
                        raise Unavailable('ClickHouse stream returned an unexpected row')
                    for i in floating:
                        if values[i] is not None:values[i]=float(values[i])
                    yield dict(zip(names,values))
            except ValueError as exc:
                raise Unavailable('ClickHouse stream returned malformed data') from None
            except (URLError,TimeoutError,OSError) as exc:
                raise Unavailable('ClickHouse stream interrupted: '+type(exc).__name__) from None

    def insert(self,table,rows):
        from serving.config import identifier
        identifier(table)
        if not rows:return
        if table in ('windows','baselines','bursts'):
            from .schema import columns
            from .binary import rows as encode_rows
            fields=[('scope','String'),('publication_id','String'),('row_key','String'),*columns(table)]
            names=','.join('`'+name+'`' for name,_ in fields)
            self.execute('INSERT INTO '+table+' ('+names+') FORMAT RowBinary',binary=encode_rows(fields,rows),
                         block_rows=min(max(len(rows),500),20000))
        else:self.execute('INSERT INTO '+table,rows)
