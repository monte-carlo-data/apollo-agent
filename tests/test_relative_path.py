from unittest import TestCase

from apollo.integrations.http.relative_path import validate_relative_rest_path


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
