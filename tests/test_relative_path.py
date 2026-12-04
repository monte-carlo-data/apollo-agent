from unittest import TestCase

from apollo.integrations.http.relative_path import (
    raw_url_trusted_host,
    validate_relative_rest_path,
)


class TestValidateRelativeRestPath(TestCase):
    def test_dot_segments_rejected(self):
        for path in (
            "/a/../b",
            "/..",
            "/a/..",
            "/a/./b",
            "/a/%2e%2e/b",
            "/a/%2E%2e/b",
            "/a/.%2e/b",
            "/a/%2e/b",
        ):
            with self.subTest(path=path), self.assertRaises(ValueError):
                validate_relative_rest_path(path)

    def test_dots_inside_segments_or_query_allowed(self):
        for path in ("/a/..b/c", "/a/b.c", "/a/...", "/a/b?x=../y", "/a/b#.."):
            with self.subTest(path=path):
                validate_relative_rest_path(path)


_HOSTS = ("api.powerbi.com", "api.fabric.microsoft.com")
_FACTORY = (
    "/subscriptions/s/resourceGroups/rg/providers/Microsoft.DataFactory/factories/f/"
)


class TestRawUrlTrustedHost(TestCase):
    def test_returns_matched_host(self):
        for url, host in (
            ("https://api.powerbi.com/v1.0/myorg", "api.powerbi.com"),
            ("https://api.fabric.microsoft.com/v1/items", "api.fabric.microsoft.com"),
            ("https://api.powerbi.com:443/v1.0", "api.powerbi.com"),
            ("HTTPS://API.PowerBI.com/v1.0", "api.powerbi.com"),
        ):
            with self.subTest(url=url):
                self.assertEqual(host, raw_url_trusted_host(url, _HOSTS))

    def test_untrusted_urls_rejected(self):
        for url in (
            None,
            "",
            "https://evil.example.com\\@api.powerbi.com/x",
            "https://api.powerbi.com/x\\y",
            "https://api.powerbi.com@evil.example.com/x",
            "https://user@api.powerbi.com/x",
            "https://api.powerbi.com.evil.example.com/x",
            "https://evilapi.powerbi.com/x",
            "https://api.powerbi.com:8443/x",
            "https://api.powerbi.com",
            "https://api.powerbi.com?x=1",
            "http://api.powerbi.com/x",
            " https://api.powerbi.com/x",
        ):
            with self.subTest(url=url):
                self.assertIsNone(raw_url_trusted_host(url, _HOSTS))

    def test_path_prefix(self):
        hosts = ("management.azure.com",)
        inside = "https://management.azure.com" + _FACTORY + "pipelines?api-version=1"
        self.assertEqual(
            "management.azure.com", raw_url_trusted_host(inside, hosts, _FACTORY)
        )
        self.assertEqual(
            "management.azure.com",
            raw_url_trusted_host(
                inside.replace("resourceGroups", "resourcegroups"), hosts, _FACTORY
            ),
        )
        self.assertEqual(
            "management.azure.com",
            raw_url_trusted_host(
                inside.replace(".com/", ".com:443/", 1), hosts, _FACTORY
            ),
        )
        for url in (
            "https://management.azure.com" + _FACTORY.replace("/f/", "/fother/") + "x",
            "https://management.azure.com/subscriptions/other/x",
            "https://management.azure.com" + _FACTORY.rstrip("/"),
            "https://management.azure.com" + _FACTORY + "x\\y",
        ):
            with self.subTest(url=url):
                self.assertIsNone(raw_url_trusted_host(url, hosts, _FACTORY))
