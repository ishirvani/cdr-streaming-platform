import os
import json
import base64

from pathlib import Path
from urllib.parse import urlencode
from urllib.request import (
    Request, build_opener, ProxyHandler,
    HTTPRedirectHandler,
)


class ClickHouseUnavailable(Exception):
    pass


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def query(sql, params=None):
    if not sql.lstrip().upper().startswith("SELECT "):
        raise ValueError("Only SELECT is allowed")

    try:
        secret = Path(
            os.environ["CDR_CH_PASSWORD_FILE"]
        ).read_text().strip()

        if not secret:
            raise ValueError("Empty credential")

        token = base64.b64encode(
            f"cdr_api_reader:{secret}".encode()
        ).decode()

        args = {
            "readonly": "1",
            "wait_end_of_query": "1",
        }

        for key, value in (params or {}).items():
            args[f"param_{key}"] = value

        url = (
            (
            os.environ.get(
                "CDR_CH_ENDPOINT",
                "http://127.0.0.1:8123"
            ).rstrip("/") + "/?"
        )
            + urlencode(args)
        )

        request = Request(
            url,
            data=(sql + " FORMAT JSONEachRow").encode(),
            headers={
                "Authorization": f"Basic {token}"
            },
        )

        opener = build_opener(
            ProxyHandler({}), NoRedirect()
        )

        with opener.open(
            request, timeout=5
        ) as response:
            payload = response.read(8_000_001)

        if len(payload) > 8_000_000:
            raise ValueError("Response too large")

        rows = [
            json.loads(line)
            for line in payload.decode().splitlines()
            if line.strip()
        ]

        if not all(isinstance(r, dict) for r in rows):
            raise ValueError("Invalid response")

        return rows

    except Exception:
        raise ClickHouseUnavailable(
            "ClickHouse unavailable"
        ) from None
