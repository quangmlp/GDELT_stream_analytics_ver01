"""Optional existing-Firefox visual smoke, using its local Marionette protocol.

No browser installation, third-party automation dependency, or default-profile change.
"""
import argparse
import base64
import json
import os
from pathlib import Path
import socket
import subprocess
import time
from urllib.parse import urlencode
from storage.local import atomic_json,now


def run(directory,scope,publication,endpoint,expected_text='X',expected_count='15'):
    root=Path(directory).resolve();root.mkdir(parents=True,exist_ok=False)
    profile=root/'profile';profile.mkdir()
    with socket.socket() as reserved:
        reserved.bind(('127.0.0.1',0));port=reserved.getsockname()[1]
    (profile/'user.js').write_text('user_pref("marionette.port",'+str(port)+');\n'
        'user_pref("browser.shell.checkDefaultBrowser",false);\n'
        'user_pref("browser.startup.homepage_override.mstone","ignore");\n')
    log=(root/'firefox.log').open('w');started=now();conn=None;seq=0;begun=time.monotonic()
    command=['firefox','--headless','--no-remote','--marionette','--profile',str(profile)]
    process=subprocess.Popen(command,stdout=log,stderr=subprocess.STDOUT,
        env={**os.environ,'MOZ_HEADLESS_WIDTH':'1440','MOZ_HEADLESS_HEIGHT':'1000'})
    def receive():
        size=b''
        while (part:=conn.recv(1))!=b':':
            if not part:raise EOFError('Firefox connection closed')
            size+=part
        data=b''
        while len(data)<int(size):data+=conn.recv(int(size)-len(data))
        return json.loads(data)
    def call(name,params=None):
        nonlocal seq
        seq+=1;body=json.dumps([0,seq,name,params or {}]).encode()
        conn.sendall(str(len(body)).encode()+b':'+body)
        response=receive()
        if response[2]:raise RuntimeError(name+': '+str(response[2].get('error')))
        return response[3]
    def script(value):return call('WebDriver:ExecuteScript',{'script':value,'args':[],
            'newSandbox':False,'sandbox':None})['value']
    def wait_for(expression,timeout=60):
        end=time.monotonic()+timeout
        while time.monotonic()<end:
            if script('return '+expression):return
            time.sleep(.3)
        raise TimeoutError('Browser UI did not reach expected state')
    def element(selector):
        result=call('WebDriver:FindElement',{'using':'css selector','value':selector})['value']
        return next(iter(result.values()))
    try:
        deadline=time.monotonic()+45
        while conn is None:
            try:conn=socket.create_connection(('127.0.0.1',port),timeout=2)
            except OSError:
                if time.monotonic()>deadline:raise TimeoutError('Firefox Marionette did not start')
                time.sleep(.3)
        conn.settimeout(60);receive()
        call('WebDriver:NewSession',{'capabilities':{'alwaysMatch':{'acceptInsecureCerts':True}}})
        base=os.environ.get('M08_GRAFANA_URL','http://127.0.0.1:3000')
        call('WebDriver:Navigate',{'url':base+'/login'})
        wait_for('document.querySelector("input[name=user]") !== null')
        for selector,text in [('input[name=user]',os.environ.get('M08_GRAFANA_USER','admin')),
                              ('input[name=password]',os.environ['GRAFANA_PASSWORD'])]:
            call('WebDriver:ElementSendKeys',{'id':element(selector),'text':text})
        call('WebDriver:ElementClick',{'id':element('button[type=submit]')})
        wait_for('!window.location.pathname.startsWith("/login")')
        variables={'var-scope':scope,'var-publication':publication,'var-width':'15',
                   'var-endpoint':endpoint,'var-kind':'theme','var-dimension':'ALL',
                   'var-country':'ALL','var-category_level':'root'}
        call('WebDriver:Navigate',{'url':base+'/d/gdelt-phase4?'+urlencode(variables)})
        wait_for('document.body.innerText.includes("Which themes increased most strongly?")')
        wait_for('document.body.innerText.includes('+json.dumps(expected_text)+')')
        time.sleep(2)
        initial=script('return document.body.innerText')
        assert expected_text in initial and expected_count in initial,'Positive analytical fixture not visible'
        overview=call('WebDriver:TakeScreenshot',{'id':None,'highlights':[],'full':False})['value']
        (root/'overview.png').write_bytes(base64.b64decode(overview))
        script('''window.__p4queries=[];const original=window.fetch;window.fetch=async function(...args){
          const response=await original.apply(this,args);
          if(String(args[0]).includes('/api/ds/query')) response.clone().json().then(value=>window.__p4queries.push({body:args[1]?.body,response:value}));
          return response;};return true;''')
        scroll=script('''return Array.from(document.querySelectorAll('div')).filter(e=>e.clientHeight>400 && e.scrollHeight>e.clientHeight+300).map(e=>({tag:e.tagName,classes:e.className,height:e.scrollHeight,visible:e.clientHeight}));''')
        atomic_json(root/'scroll-containers.json',{'containers':scroll})
        maximum=max([v['height'] for v in scroll]+[script('return document.documentElement.scrollHeight')])
        for offset in range(0,min(maximum,12000),500):
            script('''const y='''+str(offset)+''';window.scrollTo(0,y);for(const e of document.querySelectorAll('div')){
              if(e.clientHeight>400 && e.scrollHeight>e.clientHeight+300)e.scrollTop=y;}return true;''')
            time.sleep(.7)
        time.sleep(2)
        atomic_json(root/'browser-panel-responses.json',{'responses':script('return window.__p4queries')})
        (root/'visible-text.txt').write_text(script('return document.body.innerText'))
        body=script('return document.body.innerText')
        for error in ('An unexpected error happened','failed to create ClickHouse client','Query error'):
            assert error not in body,error
        png=call('WebDriver:TakeScreenshot',{'id':None,'highlights':[],'full':False})['value']
        (root/'dashboard.png').write_bytes(base64.b64decode(png))
        atomic_json(root/'result.json',{'result':'PASS','started_at':started,'finished_at':now(),
                    'duration_seconds':time.monotonic()-begun,'browser_command':command,
                    'scope':scope,'publication':publication,'endpoint':endpoint,
                    'expected_text':expected_text,'expected_count':expected_count,
                    'screenshot':str(root/'dashboard.png'),
                    'checks':'Browser login, provisioned dashboard, positive analytical text/count in initial viewport; lower-panel scroll without query errors'})
        print('Browser smoke PASS',root)
    finally:
        if conn:
            try:call('WebDriver:Quit')
            except Exception:pass
            conn.close()
        try:process.wait(timeout=10)
        except subprocess.TimeoutExpired:process.terminate();process.wait(timeout=10)
        log.close()


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    for name in ('directory','scope','publication','endpoint'):p.add_argument('--'+name,required=True)
    p.add_argument('--expected-text',default='X');p.add_argument('--expected-count',default='15')
    a=p.parse_args();run(a.directory,a.scope,a.publication,a.endpoint,a.expected_text,a.expected_count)
