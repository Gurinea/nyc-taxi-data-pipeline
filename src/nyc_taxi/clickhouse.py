"""Minimal HTTPS client and Lockbox access without third-party dependencies."""

from __future__ import annotations

import base64
import json
import ssl
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any, Iterable, Mapping


METADATA_TOKEN_URL = (
    "http://169.254.169.254/computeMetadata/v1/instance/"
    "service-accounts/default/token"
)
LOCKBOX_PAYLOAD_URL = "https://payload.lockbox.api.cloud.yandex.net/lockbox/v1/secrets/{}/payload"
YANDEX_ROOT_CA_PEM = """-----BEGIN CERTIFICATE-----
MIIFGTCCAwGgAwIBAgIQJMM7ZIy2SYxCBgK7WcFwnjANBgkqhkiG9w0BAQ0FADAf
MR0wGwYDVQQDExRZYW5kZXhJbnRlcm5hbFJvb3RDQTAeFw0xMzAyMTExMzQxNDNa
Fw0zMzAyMTExMzUxNDJaMB8xHTAbBgNVBAMTFFlhbmRleEludGVybmFsUm9vdENB
MIICIjANBgkqhkiG9w0BAQEFAAOCAg8AMIICCgKCAgEAgb4xoQjBQ7oEFk8EHVGy
1pDEmPWw0Wgw5nX9RM7LL2xQWyUuEq+Lf9Dgh+O725aZ9+SO2oEs47DHHt81/fne
5N6xOftRrCpy8hGtUR/A3bvjnQgjs+zdXvcO9cTuuzzPTFSts/iZATZsAruiepMx
SGj9S1fGwvYws/yiXWNoNBz4Tu1Tlp0g+5fp/ADjnxc6DqNk6w01mJRDbx+6rlBO
aIH2tQmJXDVoFdrhmBK9qOfjxWlIYGy83TnrvdXwi5mKTMtpEREMgyNLX75UjpvO
NkZgBvEXPQq+g91wBGsWIE2sYlguXiBniQgAJOyRuSdTxcJoG8tZkLDPRi5RouWY
gxXr13edn1TRDGco2hkdtSUBlajBMSvAq+H0hkslzWD/R+BXkn9dh0/DFnxVt4XU
5JbFyd/sKV/rF4Vygfw9ssh1ZIWdqkfZ2QXOZ2gH4AEeoN/9vEfUPwqPVzL0XEZK
r4s2WjU9mE5tHrVsQOZ80wnvYHYi2JHbl0hr5ghs4RIyJwx6LEEnj2tzMFec4f7o
dQeSsZpgRJmpvpAfRTxhIRjZBrKxnMytedAkUPguBQwjVCn7+EaKiJfpu42JG8Mm
+/dHi+Q9Tc+0tX5pKOIpQMlMxMHw8MfPmUjC3AAd9lsmCtuybYoeN2IRdbzzchJ8
l1ZuoI3gH7pcIeElfVSqSBkCAwEAAaNRME8wCwYDVR0PBAQDAgGGMA8GA1UdEwEB
/wQFMAMBAf8wHQYDVR0OBBYEFKu5xf+h7+ZTHTM5IoTRdtQ3Ti1qMBAGCSsGAQQB
gjcVAQQDAgEAMA0GCSqGSIb3DQEBDQUAA4ICAQAVpyJ1qLjqRLC34F1UXkC3vxpO
nV6WgzpzA+DUNog4Y6RhTnh0Bsir+I+FTl0zFCm7JpT/3NP9VjfEitMkHehmHhQK
c7cIBZSF62K477OTvLz+9ku2O/bGTtYv9fAvR4BmzFfyPDoAKOjJSghD1p/7El+1
eSjvcUBzLnBUtxO/iYXRNo7B3+1qo4F5Hz7rPRLI0UWW/0UAfVCO2fFtyF6C1iEY
/q0Ldbf3YIaMkf2WgGhnX9yH/8OiIij2r0LVNHS811apyycjep8y/NkG4q1Z9jEi
VEX3P6NEL8dWtXQlvlNGMcfDT3lmB+tS32CPEUwce/Ble646rukbERRwFfxXojpf
C6ium+LtJc7qnK6ygnYF4D6mz4H+3WaxJd1S1hGQxOb/3WVw63tZFnN62F6/nc5g
6T44Yb7ND6y3nVcygLpbQsws6HsjX65CoSjrrPn0YhKxNBscF7M7tLTW/5LK9uhk
yjRCkJ0YagpeLxfV1l1ZJZaTPZvY9+ylHnWHhzlq0FzcrooSSsp4i44DB2K7O2ID
87leymZkKUY6PMDa4GkDJx0dG4UXDhRETMf+NkYgtLJ+UIzMNskwVDcxO4kVL+Hi
Pj78bnC5yCw8P5YylR45LdxLzLO68unoXOyFz1etGXzszw8lJI9LNubYxk77mK8H
LpuQKbSbIERsmR+QqQ==
-----END CERTIFICATE-----"""


class ClickHouseError(RuntimeError):
    """Raised for a failed ClickHouse request."""


@dataclass(frozen=True)
class ClickHouseCredentials:
    host: str
    port: int
    database: str
    user: str
    password: str
    secure: bool = True


class ClickHouseHttpClient:
    def __init__(self, credentials: ClickHouseCredentials, timeout: int = 120) -> None:
        self.credentials = credentials
        self.timeout = timeout
        scheme = "https" if credentials.secure else "http"
        self.base_url = f"{scheme}://{credentials.host}:{credentials.port}/"
        self.ssl_context = _create_ssl_context() if credentials.secure else None

    def execute(self, query: str, data: bytes | None = None) -> bytes:
        params = urllib.parse.urlencode({"database": self.credentials.database, "query": query})
        request = urllib.request.Request(
            f"{self.base_url}?{params}",
            data=data if data is not None else b"",
            method="POST",
            headers={
                "Authorization": _basic_auth(self.credentials.user, self.credentials.password),
                "Content-Type": "application/octet-stream",
            },
        )
        try:
            with urllib.request.urlopen(
                request,
                timeout=self.timeout,
                context=self.ssl_context,
            ) as response:
                return response.read()
        except Exception as exc:
            raise ClickHouseError(f"ClickHouse request failed: {exc}") from exc

    def query_json(self, query: str) -> dict[str, Any]:
        payload = self.execute(query.rstrip().rstrip(";") + " FORMAT JSON")
        return json.loads(payload.decode("utf-8"))

    def insert_rows(
        self,
        table: str,
        rows: Iterable[Mapping[str, Any]],
        *,
        batch_size: int,
    ) -> int:
        inserted = 0
        batch: list[bytes] = []
        for row in rows:
            batch.append(json.dumps(_json_safe(row), ensure_ascii=False).encode("utf-8"))
            if len(batch) >= batch_size:
                self.execute(f"INSERT INTO {table} FORMAT JSONEachRow", b"\n".join(batch) + b"\n")
                inserted += len(batch)
                batch.clear()
        if batch:
            self.execute(f"INSERT INTO {table} FORMAT JSONEachRow", b"\n".join(batch) + b"\n")
            inserted += len(batch)
        return inserted


def get_lockbox_payload(secret_id: str) -> dict[str, str]:
    token_request = urllib.request.Request(
        METADATA_TOKEN_URL,
        headers={"Metadata-Flavor": "Google"},
    )
    with urllib.request.urlopen(token_request, timeout=10) as response:
        token_data = json.loads(response.read().decode("utf-8"))
    token = token_data.get("access_token") or token_data.get("accessToken")
    if not token:
        raise RuntimeError("Metadata service did not return an IAM token")

    payload_request = urllib.request.Request(
        LOCKBOX_PAYLOAD_URL.format(secret_id),
        headers={"Authorization": f"Bearer {token}"},
    )
    with urllib.request.urlopen(payload_request, timeout=30) as response:
        payload = json.loads(response.read().decode("utf-8"))
    result: dict[str, str] = {}
    for entry in payload.get("entries", []):
        key = entry.get("key")
        value = entry.get("textValue", entry.get("text_value"))
        if key and value is not None:
            result[str(key)] = str(value)
    return result


def credentials_from_config(
    config: Any,
    *,
    host_override: str | None = None,
    secret_id_override: str | None = None,
) -> ClickHouseCredentials:
    host = host_override or config.clickhouse.host
    secret_id = secret_id_override or config.clickhouse.secret_id
    if not host or host.startswith("${"):
        raise RuntimeError("ClickHouse host is not configured")
    if not secret_id or secret_id.startswith("${"):
        raise RuntimeError("ClickHouse Lockbox secret ID is not configured")
    payload = get_lockbox_payload(secret_id)
    password = payload.get("clickhouse_password")
    if not password:
        raise RuntimeError("Lockbox payload has no clickhouse_password entry")
    return ClickHouseCredentials(
        host=host,
        port=config.clickhouse.port,
        database=config.clickhouse.database,
        user=config.clickhouse.user,
        password=password,
        secure=config.clickhouse.secure,
    )


def split_sql_statements(text: str) -> list[str]:
    statements: list[str] = []
    buffer: list[str] = []
    quote: str | None = None
    escaped = False
    for character in text:
        if escaped:
            buffer.append(character)
            escaped = False
            continue
        if character == "\\" and quote:
            buffer.append(character)
            escaped = True
            continue
        if character in ("'", '"', "`"):
            if quote == character:
                quote = None
            elif quote is None:
                quote = character
            buffer.append(character)
            continue
        if character == ";" and quote is None:
            statement = "".join(buffer).strip()
            if statement:
                statements.append(statement)
            buffer.clear()
            continue
        buffer.append(character)
    tail = "".join(buffer).strip()
    if tail:
        statements.append(tail)
    return statements


def _create_ssl_context() -> ssl.SSLContext:
    # Managed ClickHouse uses the Yandex internal CA documented for HTTPS clients.
    return ssl.create_default_context(cadata=YANDEX_ROOT_CA_PEM)


def _basic_auth(user: str, password: str) -> str:
    token = base64.b64encode(f"{user}:{password}".encode("utf-8")).decode("ascii")
    return f"Basic {token}"


def _json_safe(row: Mapping[str, Any]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in row.items():
        if isinstance(value, datetime):
            if value.tzinfo is not None:
                value = value.astimezone(timezone.utc).replace(tzinfo=None)
            result[key] = value.strftime("%Y-%m-%d %H:%M:%S.%f")
        elif isinstance(value, date):
            result[key] = value.isoformat()
        elif isinstance(value, Decimal):
            result[key] = float(value)
        elif isinstance(value, bytes):
            result[key] = value.decode("utf-8")
        else:
            result[key] = value
    return result
