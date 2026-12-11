"""Stage A Secret and TLS material: inventory, generation and validation. Never contacts a cluster.

Output layout is exactly what `deployment install-secrets --directory` consumes:
<output>/secrets/<secret-name>/<key>. Authority material (CA key, truststore password)
and the value-free manifest live beside it in <output>/authority and <output>/manifest.json;
install-secrets never reads them. Profiles: `stage-a` (deployment material, public roots
from the pinned A1 ca-certificates package) and `test` (isolated native kits only).
"""
import argparse
from datetime import datetime,timezone
import hashlib
import io
import json
import os
from pathlib import Path
import re
import secrets
import string
import subprocess
import tarfile
import tempfile

from .kubernetes import render
from .package import ROOT,write_json
from .settings import SECRET_KEYS,example,load,s3_identities

# Derived by install-secrets from the five object identities, never generated directly.
DERIVED={'gdelt-s3-server':{'keys':['s3.json'],'from':[f'gdelt-object-{r}' for r in ('admin','bronze','owner','worker','reader')]}}
KAFKA_PRINCIPALS={'kafka-server':'gdelt-kafka','kafka-producer':'gdelt-producer',
                  'kafka-consumer':'gdelt-consumer','kafka-initializer':'gdelt-initializer'}
SERVERS={'postgres':'postgres','s3':'seaweedfs','clickhouse':'clickhouse','grafana':'grafana'}
VERIFIER='gdelt-verifier'
PUBLIC_ROOTS_SHA256='f7025ab9b24cd73215510931037b02d6960d89584d0d00afba81851abdbe6ef1'
PUBLIC_ROOTS_DEB=ROOT/'.local-data/deployment/a1-qualification-20261204/ca-certificates.deb'
PINNED_KEYTOOL=ROOT/'.local-data/runtimes/ubuntu-openjdk-17.0.21.0.3/usr/lib/jvm/java-17-openjdk-amd64/bin/keytool'
PROFILES={'stage-a':{'ca_days':365,'leaf_days':90,'min_valid_days':30,'label':'GDELT Stage A internal CA'},
          'test':{'ca_days':3,'leaf_days':3,'min_valid_days':1,'label':'TEST-ONLY GDELT qualification CA'}}


def openssl(*args,input=None):
    result=subprocess.run(['openssl',*map(str,args)],input=input,capture_output=True)
    if result.returncode:raise ValueError('openssl '+str(args[0])+' failed')
    return result.stdout.decode()


def domain(c):return f'{c["namespace"]}.svc.{c["cluster_dns"]}'


def tls_specs(c):
    """Every TLS Secret: subject, exact SANs and extended key usages."""
    d=domain(c);specs={}
    for name,service in SERVERS.items():
        specs[name]={'cn':f'{service}.{d}','san':[f'{service}.{d}',f'{service}-headless.{d}'],'eku':['serverAuth']}
    specs['kafka-server']={'cn':'gdelt-kafka','san':[f'kafka-0.kafka-headless.{d}',f'kafka.{d}'],'eku':['serverAuth','clientAuth']}
    for role in ('producer','consumer','initializer'):
        specs['kafka-'+role]={'cn':KAFKA_PRINCIPALS['kafka-'+role],'san':[],'eku':['clientAuth']}
    return specs


# ------------------------------------------------------------------ inventory

def references(c):
    """Secret name -> referenced keys ('*' = whole Secret mounted) and consumers, from rendered resources."""
    rendered=render(c);items=list(rendered['foundation']['items'])+list(rendered['jobs'].values())
    refs={}
    def add(name,key,consumer):
        entry=refs.setdefault(name,{'keys':set(),'consumers':set()})
        entry['keys'].add(key);entry['consumers'].add(consumer)
    for item in items:
        if item['kind'] not in ('StatefulSet','Deployment','Job'):continue
        pod=item['spec']['template']['spec'];consumer=item['kind']+'/'+item['metadata']['name']
        for v in pod.get('volumes',[]):
            if 'secret' in v:add(v['secret']['secretName'],'*',consumer)
        for container in pod.get('containers',[])+pod.get('initContainers',[]):
            for e in container.get('env',[]):
                ref=e.get('valueFrom',{}).get('secretKeyRef')
                if ref:add(ref['name'],ref['key'],consumer)
            for source in container.get('envFrom',[]):
                if 'secretRef' in source:add(source['secretRef']['name'],'*',consumer)
    return refs


def kind(name):
    if name=='gdelt-trust':return 'internal CA plus pinned public roots (PEM), JKS truststore of the internal CA'
    if name.endswith('-tls'):return 'certificate set: internal CA, EC P-256 leaf, PKCS8 key'
    if name.startswith('gdelt-object-'):return 'S3 access/secret key pair'
    if name=='gdelt-spark':return 'Spark RPC shared secret (48 alphanumeric)'
    if name=='gdelt-grafana-verifier':return 'dedicated Grafana verifier username and password'
    if name in DERIVED:return 'derived by install-secrets'
    return 'random password (32 alphanumeric)'


def inventory(c):
    """Exact Stage A Secret inventory; reports referenced-but-undefined and unused definitions."""
    refs=references(c);defined={**SECRET_KEYS,**{k:v['keys'] for k,v in DERIVED.items()}}
    derivation_inputs={x for v in DERIVED.values() for x in v['from']}
    rows=[];missing=[];unused=[];bad_keys=[]
    for name in sorted(set(defined)|set(refs)):
        entry=refs.get(name,{'keys':set(),'consumers':set()})
        consumers=sorted(entry['consumers'])
        if name in derivation_inputs:consumers.append('install-secrets -> gdelt-s3-server identity')
        if name not in defined:missing.append(name)
        elif not consumers:unused.append(name)
        named=sorted(k for k in entry['keys'] if k!='*')
        if any(k not in defined.get(name,[]) for k in named):bad_keys.append(name)
        rows.append({'secret':name,'keys':list(defined.get(name,named)),'consumers':consumers,'material':kind(name),
                     'source':'derived' if name in DERIVED else 'generated'})
    return {'secrets':rows,'kubernetes_secrets':len(rows),'generated':len(SECRET_KEYS),'derived':sorted(DERIVED),
            'referenced_but_undefined':missing,'defined_but_unused':unused,'undefined_keys':bad_keys}


# ----------------------------------------------------------------- generation

def token(length=32):
    alphabet=string.ascii_letters+string.digits
    return ''.join(secrets.choice(alphabet) for _ in range(length))


def private(path,value):
    path.parent.mkdir(parents=True,exist_ok=True,mode=0o700)
    data=value if isinstance(value,bytes) else value.encode()
    fd=os.open(path,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600)
    with os.fdopen(fd,'wb') as f:f.write(data)


def public_roots(deb=PUBLIC_ROOTS_DEB,expected=PUBLIC_ROOTS_SHA256):
    """Mozilla roots from the pinned, signature-verified A1 ca-certificates package."""
    raw=Path(deb).read_bytes()
    if hashlib.sha256(raw).hexdigest()!=expected:raise ValueError('Pinned ca-certificates package checksum differs')
    result=subprocess.run(['dpkg-deb','--fsys-tarfile',str(deb)],capture_output=True)
    if result.returncode:raise ValueError('Cannot read the pinned ca-certificates package')
    roots=[]
    with tarfile.open(fileobj=io.BytesIO(result.stdout)) as archive:
        for member in sorted(archive.getmembers(),key=lambda m:m.name):
            if member.isfile() and member.name.startswith('./usr/share/ca-certificates/mozilla/') and member.name.endswith('.crt'):
                roots.append(archive.extractfile(member).read().decode().strip()+'\n')
    if len(roots)<100:raise ValueError('Unexpectedly few public roots in the pinned package')
    return roots


def extension_file(directory,name,spec):
    lines=['basicConstraints=critical,CA:FALSE','keyUsage=critical,digitalSignature,keyEncipherment',
           'extendedKeyUsage='+','.join(spec['eku']),'subjectKeyIdentifier=hash','authorityKeyIdentifier=keyid']
    if spec['san']:lines.append('subjectAltName='+','.join('DNS:'+s for s in spec['san']))
    path=directory/(name+'.ext');path.write_text('\n'.join(lines)+'\n');return path


def generate(output,c,*,profile='stage-a',keytool=None,deb=PUBLIC_ROOTS_DEB,include_public_roots=None):
    """Create the complete install-secrets layout plus authority material and a value-free manifest."""
    settings=PROFILES[profile];output=Path(output)
    if output.exists() and any(output.iterdir()):raise FileExistsError('Refusing to overwrite existing material: '+str(output))
    report=inventory(c)
    if report['referenced_but_undefined'] or report['defined_but_unused'] or report['undefined_keys']:
        raise ValueError('Secret inventory is inconsistent with rendered resources')
    output.mkdir(parents=True,exist_ok=True,mode=0o700);os.chmod(output,0o700)
    secret=output/'secrets';authority=output/'authority';secret.mkdir(mode=0o700);authority.mkdir(mode=0o700)
    roots=public_roots(deb) if (include_public_roots if include_public_roots is not None else profile=='stage-a') else []
    with tempfile.TemporaryDirectory(prefix='gdelt-material-') as scratch:
        scratch=Path(scratch)
        ca_key=authority/'ca.key';ca_crt=authority/'ca.crt'
        private(ca_key,openssl('genpkey','-algorithm','EC','-pkeyopt','ec_paramgen_curve:P-256'))
        subject=f'/CN={settings["label"]} {c["deployment_id"]}'
        (scratch/'ca.ext').write_text('basicConstraints=critical,CA:TRUE,pathlen:0\nkeyUsage=critical,keyCertSign,cRLSign\nsubjectKeyIdentifier=hash\n')
        openssl('req','-new','-x509','-key',ca_key,'-subj',subject,'-days',settings['ca_days'],
                '-addext','basicConstraints=critical,CA:TRUE,pathlen:0','-addext','keyUsage=critical,keyCertSign,cRLSign',
                '-out',scratch/'ca.crt')
        private(ca_crt,(scratch/'ca.crt').read_bytes())
        for name,spec in tls_specs(c).items():
            folder=secret/f'gdelt-{name}-tls';folder.mkdir(mode=0o700)
            key=openssl('genpkey','-algorithm','EC','-pkeyopt','ec_paramgen_curve:P-256')  # PKCS8 PEM
            private(folder/'tls.key',key)
            openssl('req','-new','-key',folder/'tls.key','-subj','/CN='+spec['cn'],'-out',scratch/(name+'.csr'))
            openssl('x509','-req','-in',scratch/(name+'.csr'),'-CA',ca_crt,'-CAkey',ca_key,
                    '-CAserial',scratch/'ca.srl','-CAcreateserial',
                    '-days',settings['leaf_days'],'-sha256','-extfile',extension_file(scratch,name,spec),'-out',scratch/(name+'.crt'))
            private(folder/'tls.crt',(scratch/(name+'.crt')).read_bytes());private(folder/'ca.crt',ca_crt.read_bytes())
        trust=secret/'gdelt-trust';trust.mkdir(mode=0o700)
        private(trust/'ca-bundle.crt',''.join(roots)+ca_crt.read_text())
        storepass=token();private(authority/'truststore-password',storepass)
        tool=Path(keytool) if keytool else (PINNED_KEYTOOL if PINNED_KEYTOOL.is_file() else Path(os.environ.get('JAVA_HOME','/usr'))/'bin/keytool')
        result=subprocess.run([str(tool),'-importcert','-noprompt','-alias','gdelt-internal-ca','-file',str(ca_crt),
                               '-keystore',str(scratch/'cacerts'),'-storetype','JKS','-storepass:file',str(authority/'truststore-password')],
                              capture_output=True)
        if result.returncode:raise ValueError('keytool could not create the truststore')
        private(trust/'cacerts',(scratch/'cacerts').read_bytes())
    for name,keys in SECRET_KEYS.items():
        if name=='gdelt-trust' or name.endswith('-tls'):continue
        folder=secret/name;folder.mkdir(mode=0o700)
        for key in keys:
            if name=='gdelt-grafana-verifier' and key=='username':value=VERIFIER
            elif key=='access-key':value=token(20)
            elif key=='secret-key':value=token(40)
            elif key=='auth-secret':value=token(48)
            else:value=token(32)
            private(folder/key,value)
    manifest=describe(output,c,profile,tool,roots)
    write_json(output/'manifest.json',manifest);os.chmod(output/'manifest.json',0o600)
    return manifest


# ----------------------------------------------------------------- validation

def certificate(path):
    text=openssl('x509','-in',path,'-noout','-subject','-issuer','-enddate','-fingerprint','-sha256',
                 '-ext','subjectAltName,extendedKeyUsage','-nameopt','RFC2253')
    subject=re.search(r'^subject=(.*)$',text,re.M)[1].strip();issuer=re.search(r'^issuer=(.*)$',text,re.M)[1].strip()
    end=datetime.strptime(re.search(r'^notAfter=(.*)$',text,re.M)[1].strip(),'%b %d %H:%M:%S %Y %Z').replace(tzinfo=timezone.utc)
    san=re.findall(r'DNS:([^,\s]+)',text)
    eku=[x for x,label in (('serverAuth','TLS Web Server Authentication'),('clientAuth','TLS Web Client Authentication')) if label in text]
    fingerprint=re.search(r'Fingerprint=([0-9A-F:]+)',text)[1]
    return {'subject':subject,'issuer':issuer,'not_after':end.isoformat(),'san':san,'eku':eku,'sha256_fingerprint':fingerprint}


def describe(output,c,profile,keytool,roots):
    """Value-free manifest: secret and key names, certificate public facts only."""
    secret=Path(output)/'secrets'
    return {'schema':'gdelt-stage-a-material-v1','profile':profile,'created_at':datetime.now(timezone.utc).isoformat(),
            'deployment_id':c['deployment_id'],'namespace':c['namespace'],'cluster_dns':c['cluster_dns'],
            'secrets':{n:sorted(p.name for p in (secret/n).iterdir()) for n in sorted(SECRET_KEYS)},
            'derived_at_install':DERIVED,
            'certificates':{n:certificate(secret/f'gdelt-{n}-tls/tls.crt') for n in tls_specs(c)},
            'authority':certificate(Path(output)/'authority/ca.crt'),
            'public_roots':{'count':len(roots),'source_sha256':PUBLIC_ROOTS_SHA256 if roots else None},
            'truststore':{'type':'JKS','alias':'gdelt-internal-ca','keytool':str(keytool)},
            'values':'never recorded'}


def validate(output,c,*,profile='stage-a',keytool=None):
    """Completeness, permissions, existing install-time TLS validation plus stricter Stage A checks."""
    from .certificates import validate as install_time
    output=Path(output);secret=output/'secrets';settings=PROFILES[profile];problems=[]
    present={p.name:sorted(x.name for x in p.iterdir()) for p in secret.iterdir()} if secret.is_dir() else {}
    if set(present)!=set(SECRET_KEYS):problems.append('Secret set differs: missing '+','.join(sorted(set(SECRET_KEYS)-set(present)))+
                                                    ' extra '+','.join(sorted(set(present)-set(SECRET_KEYS))))
    for name,keys in SECRET_KEYS.items():
        if name in present and present[name]!=sorted(keys):problems.append('Keys differ: '+name)
    for path in [output,secret,output/'authority',*secret.rglob('*'),*(output/'authority').rglob('*')]:
        mode=os.stat(path).st_mode&0o777
        if mode!=(0o700 if path.is_dir() else 0o600):problems.append('Permissions not owner-only: '+str(path.relative_to(output)))
    values={}
    for name,keys in SECRET_KEYS.items():
        for key in keys:
            path=secret/name/key
            if not path.is_file() or not path.read_bytes().strip():problems.append('Empty: '+name+'/'+key);continue
            if key in ('password','secret-key','auth-secret','access-key'):values.setdefault(path.read_text(),[]).append(name+'/'+key)
    if any(len(v)>1 for v in values.values()):problems.append('Credential values are reused across principals')
    if (secret/'gdelt-grafana-verifier/username').is_file() and (secret/'gdelt-grafana-verifier/username').read_text().strip().lower()=='admin':
        problems.append('Grafana verifier must not be admin')
    spark=secret/'gdelt-spark/auth-secret'
    if spark.is_file() and not re.fullmatch('[A-Za-z0-9_-]{32,256}',spark.read_text()):problems.append('Spark secret format')
    if problems:raise ValueError('; '.join(problems))
    install_time(secret,c)  # exactly what install-secrets will run
    authority=certificate(output/'authority/ca.crt');checks={}
    for name,spec in tls_specs(c).items():
        cert=certificate(secret/f'gdelt-{name}-tls/tls.crt')
        expected_subject='CN='+spec['cn']
        if cert['subject']!=expected_subject:raise ValueError('Subject must be CN-only: '+name)
        if sorted(cert['san'])!=sorted(spec['san']):raise ValueError('SAN set differs: '+name)
        if sorted(cert['eku'])!=sorted(spec['eku']):raise ValueError('Extended key usage differs: '+name)
        if cert['issuer']!=authority['subject']:raise ValueError('Issuer differs: '+name)
        if (datetime.fromisoformat(cert['not_after'])-datetime.now(timezone.utc)).days<settings['min_valid_days']:
            raise ValueError('Certificate expires too soon: '+name)
        if (secret/f'gdelt-{name}-tls/ca.crt').read_bytes()!=(output/'authority/ca.crt').read_bytes():
            raise ValueError('Secret CA differs from the authority: '+name)
        checks[name]={'subject':cert['subject'],'san':cert['san'],'eku':cert['eku'],'not_after':cert['not_after']}
    bundle=(secret/'gdelt-trust/ca-bundle.crt').read_text()
    if (output/'authority/ca.crt').read_text().strip() not in bundle:raise ValueError('Bundle lacks the internal CA')
    roots=bundle.count('BEGIN CERTIFICATE')-1
    if profile=='stage-a' and roots<100:raise ValueError('Stage A bundle lacks the pinned public roots needed for HTTPS GDELT acquisition')
    tool=Path(keytool) if keytool else (PINNED_KEYTOOL if PINNED_KEYTOOL.is_file() else Path(os.environ.get('JAVA_HOME','/usr'))/'bin/keytool')
    listing=subprocess.run([str(tool),'-list','-v','-keystore',str(secret/'gdelt-trust/cacerts'),'-storetype','JKS',
                            '-storepass:file',str(output/'authority/truststore-password')],capture_output=True,text=True)
    if listing.returncode:raise ValueError('The pinned Java keytool cannot open the truststore')
    entries=re.findall(r'Alias name: (\S+)',listing.stdout)
    if entries!=['gdelt-internal-ca'] or 'trustedCertEntry' not in listing.stdout or 'PrivateKeyEntry' in listing.stdout:
        raise ValueError('Truststore must hold only the internal CA as a trusted certificate')
    if authority['sha256_fingerprint'] not in listing.stdout:raise ValueError('Truststore CA fingerprint differs')
    keys={role:tuple((secret/f'gdelt-object-{role.lower()}'/k).read_text() for k in ('access-key','secret-key'))
          for role in ('ADMIN','BRONZE','OWNER','WORKER','READER')}
    s3_identities(keys)  # the derivation install-secrets performs
    return {'result':'VALID','profile':profile,'secrets':len(SECRET_KEYS),'derived':sorted(DERIVED),
            'certificates':checks,'public_roots':roots,'truststore_aliases':entries,'keytool':str(tool),
            'install_time_validation':'PASS','permissions':'owner-only'}


def template_config():
    """The template's names (namespace, cluster DNS, deployment ID) with synthetic schema-valid
    placeholders for fields that do not affect Secret names or certificate identities."""
    from .settings import validate as validate_config
    c=example();fake=lambda n:hashlib.sha256(('material-template:'+n).encode()).hexdigest()
    c.update(context='material-template',kubernetes_version='1.34.1',storage_class='material-template',
             application_artifact=fake('artifact'),kafka_cluster_id='materialtemplate000000')
    c['images']={n:'template.invalid/'+n+(':'+t if t else '')+'@sha256:'+fake(n) for n,t in
                 {'application':'','kafka':'3.9.1','postgres':'16.10-bookworm','seaweedfs':'4.53',
                  'clickhouse':'25.8.4.13','grafana':'12.2.0'}.items()}
    validate_config(c);return c


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--config',type=Path,
        help='Deployment configuration (namespace/cluster_dns/deployment_id); defaults to the example template names')
    s=p.add_subparsers(dest='mode',required=True)
    s.add_parser('inventory')
    g=s.add_parser('generate');g.add_argument('--output',type=Path,required=True);g.add_argument('--keytool',type=Path)
    g.add_argument('--profile',choices=sorted(PROFILES),default='stage-a')
    v=s.add_parser('validate');v.add_argument('--directory',type=Path,required=True);v.add_argument('--keytool',type=Path)
    v.add_argument('--profile',choices=sorted(PROFILES),default='stage-a')
    args=p.parse_args()
    c=load(args.config) if args.config else template_config()
    try:
        if args.mode=='inventory':result=inventory(c)
        elif args.mode=='generate':
            generate(args.output,c,profile=args.profile,keytool=args.keytool)
            result={'output':str(args.output),'install_directory':str(args.output/'secrets'),
                    'validation':validate(args.output,c,profile=args.profile,keytool=args.keytool)['result']}
        else:result=validate(args.directory,c,profile=args.profile,keytool=args.keytool)
    except (ValueError,OSError) as exc:p.exit(2,type(exc).__name__+': '+str(exc)[:300]+'\n')
    print(json.dumps(result,sort_keys=True,indent=2))


if __name__=='__main__':main()
