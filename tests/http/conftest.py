from io import BytesIO
from wsgiref.util import setup_testing_defaults

import pytest


@pytest.fixture
def send_request():
    def send(app, path="/jobs", method="GET", body=b"", headers=None):
        environ = {}
        setup_testing_defaults(environ)
        environ.update(PATH_INFO=path, REQUEST_METHOD=method, CONTENT_LENGTH=str(len(body)),
                       CONTENT_TYPE="application/json", **{"wsgi.input": BytesIO(body)})
        environ.update(headers or {})
        response = {}

        def start(status, response_headers):
            response.update(status=int(status.split()[0]), headers=dict(response_headers))

        response["body"] = b"".join(app(environ, start))
        return response
    return send
