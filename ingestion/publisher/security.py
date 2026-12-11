"""Kafka transport credentials stay outside source identities and persisted reports."""
from dataclasses import dataclass, field
import os
from pathlib import Path


def secret_file(variable):
    path=os.environ.get(variable)
    return Path(path).read_text().removesuffix('\n') if path else ''


@dataclass(frozen=True)
class Security:
    protocol: str = 'PLAINTEXT'
    ca: str = ''
    certificate: str = ''
    key: str = field(default='',repr=False)
    keystore: str = ''
    keystore_type: str = 'PEM'
    keystore_password: str = field(default='',repr=False)
    mechanism: str = 'SCRAM-SHA-512'
    username: str = field(default='',repr=False)
    password: str = field(default='',repr=False)

    @classmethod
    def environment(cls):
        value=cls(protocol=os.environ.get('KAFKA_SECURITY_PROTOCOL','PLAINTEXT'),
            ca=os.environ.get('KAFKA_SSL_CA_LOCATION',''),
            certificate=os.environ.get('KAFKA_SSL_CERTIFICATE_LOCATION',''),
            key=os.environ.get('KAFKA_SSL_KEY_LOCATION',''),
            keystore=os.environ.get('KAFKA_SSL_KEYSTORE_LOCATION',''),
            keystore_type=os.environ.get('KAFKA_SSL_KEYSTORE_TYPE','PEM'),
            keystore_password=secret_file('KAFKA_SSL_KEYSTORE_PASSWORD_FILE'),
            mechanism=os.environ.get('KAFKA_SASL_MECHANISM','SCRAM-SHA-512'),
            username=secret_file('KAFKA_SASL_USERNAME_FILE'),password=secret_file('KAFKA_SASL_PASSWORD_FILE'))
        value.validate()
        return value

    def validate(self):
        if self.protocol not in ('PLAINTEXT','SSL','SASL_SSL'):
            raise ValueError('Supported Kafka protocols: PLAINTEXT, SSL, SASL_SSL')
        if self.protocol=='PLAINTEXT':
            if os.environ.get('GDELT_DEPLOYMENT')=='1' or any((self.ca,self.certificate,self.key,self.keystore,self.keystore_password,self.username,self.password)):
                raise ValueError('Deployment Kafka requires authenticated TLS')
            return
        required=[self.ca]
        if self.protocol=='SSL': required += [self.certificate,self.key]
        elif (self.mechanism not in ('SCRAM-SHA-256','SCRAM-SHA-512') or not self.username or not self.password):
            raise ValueError('SASL_SSL requires SCRAM credentials')
        if any(not p or not Path(p).is_file() for p in required):
            raise ValueError('Kafka TLS credential/CA file missing')
        if any(c in self.username+self.password for c in ('\x00','\r','\n')):
            raise ValueError('Kafka SASL credentials must be single-line')

    def client(self):
        self.validate()
        if self.protocol=='PLAINTEXT': return {}
        result={'security.protocol':self.protocol,'ssl.ca.location':self.ca,
                'ssl.endpoint.identification.algorithm':'https','enable.ssl.certificate.verification':True}
        if self.protocol=='SSL':result.update({'ssl.certificate.location':self.certificate,'ssl.key.location':self.key})
        else:result.update({'sasl.mechanism':self.mechanism,'sasl.username':self.username,'sasl.password':self.password})
        return result

    def spark(self):
        self.validate()
        if self.protocol=='PLAINTEXT': return {}
        result={'kafka.security.protocol':self.protocol,'kafka.ssl.truststore.type':'PEM',
                'kafka.ssl.truststore.location':self.ca,'kafka.ssl.endpoint.identification.algorithm':'https'}
        if self.protocol=='SSL':
            if (not self.keystore or not Path(self.keystore).is_file() or
                    self.keystore_type not in ('PEM','PKCS12') or
                    self.keystore_type=='PKCS12' and not self.keystore_password or
                    self.keystore_type=='PEM' and self.keystore_password):
                raise ValueError('Spark mTLS requires a PEM keystore or password-protected PKCS12 file')
            result.update({'kafka.ssl.keystore.type':self.keystore_type,'kafka.ssl.keystore.location':self.keystore})
            if self.keystore_password:
                result.update({'kafka.ssl.keystore.password':self.keystore_password,'kafka.ssl.key.password':self.keystore_password})
        else:
            def escape(value):return value.replace('\\','\\\\').replace('"','\\"')
            result.update({'kafka.sasl.mechanism':self.mechanism,
                'kafka.sasl.jaas.config':'org.apache.kafka.common.security.scram.ScramLoginModule required '
                    f'username="{escape(self.username)}" password="{escape(self.password)}";'})
        return result


def client_config(bootstrap):
    return {'bootstrap.servers':bootstrap,**Security.environment().client()}
