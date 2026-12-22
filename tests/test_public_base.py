import os
import unittest
from email.message import Message

_OLD_PORT = os.environ.get("PORT")
os.environ["PORT"] = "8000"
import addon
if _OLD_PORT is None:
    os.environ.pop("PORT", None)
else:
    os.environ["PORT"] = _OLD_PORT


class PublicBaseTests(unittest.TestCase):
    def setUp(self):
        self.public_url = addon.PUBLIC_URL
        self.auto_url = addon._ka_auto_url

    def tearDown(self):
        addon.PUBLIC_URL = self.public_url
        addon._ka_auto_url = self.auto_url

    @staticmethod
    def handler(headers):
        handler = object.__new__(addon.Handler)
        handler.headers = Message()
        for name, value in headers.items():
            handler.headers[name] = value
        return handler

    def test_configured_public_url_has_priority_over_request_host(self):
        addon.PUBLIC_URL = "https://configured.example/"
        addon._ka_auto_url = None
        handler = self.handler({
            "Host": "raretoons.example.net",
            "X-Forwarded-Proto": "https",
        })

        self.assertEqual(handler._public_base(), "https://configured.example")

    def test_forwarded_public_host_is_used_when_not_configured(self):
        addon.PUBLIC_URL = ""
        addon._ka_auto_url = None
        handler = self.handler({
            "Host": "127.0.0.1:8000",
            "X-Forwarded-Host": "raretoons.example.net",
            "X-Forwarded-Proto": "https",
        })

        self.assertEqual(handler._public_base(), "https://raretoons.example.net")

    def test_internal_health_check_uses_learned_public_fallback(self):
        addon.PUBLIC_URL = ""
        addon._ka_auto_url = "https://public.example.net/"
        handler = self.handler({"Host": "127.0.0.1:8000"})

        self.assertEqual(handler._public_base(), "https://public.example.net/")


if __name__ == "__main__":
    unittest.main()
