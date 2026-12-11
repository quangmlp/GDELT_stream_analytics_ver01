"""Validate owner/provider-issued TLS files; never generate a production CA."""
from pathlib import Path
import subprocess


def command(args,input=None):
    r=subprocess.run(['openssl',*args],input=input,capture_output=True)
    if r.returncode:raise ValueError('TLS input verification failed; check CA, names, key and validity')
    return r.stdout


def validate(directory,c):
    root=Path(directory);domain=f'{c["namespace"]}.svc.{c["cluster_dns"]}'
    bundle=root/'gdelt-trust/ca-bundle.crt'
    hosts={'postgres':f'postgres.{domain}','s3':f'seaweedfs.{domain}',
           'clickhouse':f'clickhouse.{domain}','grafana':f'grafana.{domain}',
           'kafka-server':f'kafka-0.kafka-headless.{domain}'}
    principals={'kafka-server':'gdelt-kafka','kafka-producer':'gdelt-producer',
                'kafka-consumer':'gdelt-consumer','kafka-initializer':'gdelt-initializer'}
    for name in (*hosts,'kafka-producer','kafka-consumer','kafka-initializer'):
        folder=root/('gdelt-'+name+'-tls');crt=folder/'tls.crt';key=folder/'tls.key'
        command(['x509','-in',str(crt),'-checkend','86400','-noout'])
        purpose='sslserver' if name in hosts else 'sslclient'
        args=['verify','-CAfile',str(bundle),'-purpose',purpose]
        if name in hosts:args+=['-verify_hostname',hosts[name]]
        command([*args,str(crt)])
        # Kafka clients and brokers use the dedicated trust file, not only the common bundle.
        command(['verify','-CAfile',str(folder/'ca.crt'),str(crt)])
        cert_pub=command(['x509','-in',str(crt),'-pubkey','-noout'])
        key_pub=command(['pkey','-in',str(key),'-pubout','-passin','pass:'])
        if cert_pub!=key_pub:raise ValueError('TLS key does not match certificate: '+name)
        if name.startswith('kafka'):
            if not key.read_bytes().startswith(b'-----BEGIN PRIVATE KEY-----'):
                raise ValueError('Kafka Java PEM requires unencrypted PKCS8 private key: '+name)
            subject=command(['x509','-in',str(crt),'-subject','-noout','-nameopt','RFC2253']).decode().strip()
            if subject!='subject=CN='+principals[name]:raise ValueError('Kafka requires a CN-only subject matching the documented principal: '+name)
    # Broker is also a TLS client on the controller/inter-broker path.
    command(['verify','-CAfile',str(root/'gdelt-kafka-server-tls/ca.crt'),'-purpose','sslclient',
             str(root/'gdelt-kafka-server-tls/tls.crt')])
    command(['verify','-CAfile',str(root/'gdelt-kafka-server-tls/ca.crt'),'-verify_hostname',f'kafka.{domain}',
             str(root/'gdelt-kafka-server-tls/tls.crt')])
    return {'tls_files':'VALID','minimum_remaining_validity_seconds':86400}
