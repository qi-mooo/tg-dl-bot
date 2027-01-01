import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]


class ProxyConfigTests(unittest.TestCase):
    def test_resolve_proxy_url_precedence(self):
        from proxy_config import resolve_proxy_url

        self.assertIsNone(resolve_proxy_url({}))
        self.assertEqual(
            resolve_proxy_url({"HTTP_PROXY": "http://127.0.0.1:7890"}),
            "http://127.0.0.1:7890",
        )
        self.assertEqual(
            resolve_proxy_url({
                "HTTP_PROXY": "http://127.0.0.1:7890",
                "PROXY_URL": "socks5://127.0.0.1:1080",
            }),
            "socks5://127.0.0.1:1080",
        )

    def test_parse_telethon_proxy_http_and_socks5(self):
        from proxy_config import parse_telethon_proxy

        self.assertIsNone(parse_telethon_proxy(None))
        self.assertIsNone(parse_telethon_proxy("   "))

        http_cfg = parse_telethon_proxy("http://127.0.0.1:7890")
        self.assertEqual(
            http_cfg,
            {"proxy_type": "http", "addr": "127.0.0.1", "port": 7890, "rdns": True},
        )

        socks_cfg = parse_telethon_proxy("socks5://user:pass@10.0.0.2:1080")
        self.assertEqual(
            socks_cfg,
            {
                "proxy_type": "socks5",
                "addr": "10.0.0.2",
                "port": 1080,
                "rdns": True,
                "username": "user",
                "password": "pass",
            },
        )

        socks5h_cfg = parse_telethon_proxy("socks5h://proxy.local:1081")
        self.assertEqual(socks5h_cfg["proxy_type"], "socks5")
        self.assertEqual(socks5h_cfg["addr"], "proxy.local")
        self.assertEqual(socks5h_cfg["port"], 1081)

    def test_parse_telethon_proxy_rejects_invalid_url(self):
        from proxy_config import parse_telethon_proxy

        with self.assertRaises(ValueError):
            parse_telethon_proxy("ftp://127.0.0.1:21")
        with self.assertRaises(ValueError):
            parse_telethon_proxy("socks5://127.0.0.1")

    def test_main_wires_proxy_to_bot_and_userbot(self):
        src = (REPO_ROOT / "main.py").read_text(encoding="utf-8")
        self.assertIn("resolve_proxy_url", src)
        self.assertIn("parse_telethon_proxy", src)
        self.assertIn("AiohttpSession(proxy=PROXY_URL)", src)
        self.assertIn("proxy=parse_telethon_proxy(PROXY_URL)", src)


if __name__ == "__main__":
    unittest.main()
