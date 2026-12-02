"""One-shot security bootstrap for the lakehouse platform.

* /certs/ca.pem                 internal certificate authority (trusted by clients)
* /certs/trino-keystore.pem     Trino private key + certificate chain
* /trino-auth/password.db       bcrypt password file for Trino's PASSWORD authenticator

Certificates are created once and reused; the password file is rebuilt on every
start so that changing a password in .env only needs `docker compose up -d`.
"""
import datetime as dt
import ipaddress
import os
from pathlib import Path

import bcrypt
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID

CERT_DIR = Path("/certs")
AUTH_DIR = Path("/trino-auth")

# Trino login -> environment variable holding its password
TRINO_USERS = {
    "admin": "TRINO_ADMIN_PASSWORD",
    "svc_dbt": "TRINO_DBT_PASSWORD",
    "svc_superset": "TRINO_SUPERSET_PASSWORD",
    "svc_openmetadata": "TRINO_OPENMETADATA_PASSWORD",
    "analyst": "TRINO_ANALYST_PASSWORD",
    "pp_branch_manager": "TRINO_BRANCH_MANAGER_PASSWORD",
}


def _key():
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


def _pem_key(key):
    return key.private_bytes(serialization.Encoding.PEM,
                             serialization.PrivateFormat.PKCS8,
                             serialization.NoEncryption())


def build_certificates():
    if (CERT_DIR / "trino-keystore.pem").exists():
        print("certificates already present - keeping them")
        return
    now = dt.datetime.now(dt.timezone.utc)
    ca_key = _key()
    ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "Lakehouse Internal CA")])
    ca_cert = (x509.CertificateBuilder()
               .subject_name(ca_name).issuer_name(ca_name)
               .public_key(ca_key.public_key())
               .serial_number(x509.random_serial_number())
               .not_valid_before(now - dt.timedelta(minutes=5))
               .not_valid_after(now + dt.timedelta(days=3650))
               .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
               .add_extension(x509.KeyUsage(digital_signature=True, key_cert_sign=True, crl_sign=True,
                                            content_commitment=False, key_encipherment=False,
                                            data_encipherment=False, key_agreement=False,
                                            encipher_only=False, decipher_only=False), critical=True)
               .sign(ca_key, hashes.SHA256()))

    key = _key()
    san = x509.SubjectAlternativeName([
        x509.DNSName("trino"), x509.DNSName("localhost"),
        x509.IPAddress(ipaddress.ip_address("127.0.0.1")),
    ])
    cert = (x509.CertificateBuilder()
            .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "trino")]))
            .issuer_name(ca_name)
            .public_key(key.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(now - dt.timedelta(minutes=5))
            .not_valid_after(now + dt.timedelta(days=825))
            .add_extension(san, critical=False)
            .add_extension(x509.ExtendedKeyUsage([x509.oid.ExtendedKeyUsageOID.SERVER_AUTH]), critical=False)
            .sign(ca_key, hashes.SHA256()))

    CERT_DIR.mkdir(parents=True, exist_ok=True)
    ca_pem = ca_cert.public_bytes(serialization.Encoding.PEM)
    cert_pem = cert.public_bytes(serialization.Encoding.PEM)
    (CERT_DIR / "ca.pem").write_bytes(ca_pem)
    (CERT_DIR / "trino-cert.pem").write_bytes(cert_pem)
    (CERT_DIR / "trino-keystore.pem").write_bytes(_pem_key(key) + cert_pem + ca_pem)
    for f in CERT_DIR.iterdir():
        f.chmod(0o644)
    print("generated internal CA and Trino TLS certificate")


def build_password_file():
    AUTH_DIR.mkdir(parents=True, exist_ok=True)
    lines = []
    for user, env in TRINO_USERS.items():
        password = os.environ.get(env)
        if not password:
            raise SystemExit(f"{env} is not set")
        # Trino requires the $2y$ bcrypt prefix and a cost of at least 8
        hashed = bcrypt.hashpw(password.encode(), bcrypt.gensalt(rounds=10)).decode()
        lines.append(f"{user}:{hashed.replace('$2b$', '$2y$', 1)}")
    target = AUTH_DIR / "password.db"
    target.write_text("\n".join(lines) + "\n")
    target.chmod(0o644)
    print(f"wrote {len(lines)} Trino users to {target}")


if __name__ == "__main__":
    build_certificates()
    build_password_file()
