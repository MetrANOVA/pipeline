#!/usr/bin/env python3

import datetime
import json
import os
import sys
import unittest
from ipaddress import IPv4Address, IPv6Address
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../..')))

from metranova.cachers.dynamic_metadata import (
    DynamicMetadataCacher,
    MetadataLink,
    normalize_value,
    quote_identifier,
)

T0 = datetime.datetime(2026, 1, 1)
T1 = datetime.datetime(2026, 1, 2)


def _link_row(link_id, meta_slug, data_slug, match, id_name, ref_name, id_column_created=True):
    return (link_id, meta_slug, data_slug, json.dumps(match), id_name, ref_name, id_column_created)


def _mock_client(link_rows, meta_rows_by_slug):
    """meta_rows_by_slug maps meta_slug -> list of dicts; rows are returned in SELECT column order."""
    client = MagicMock()

    def query_side_effect(sql):
        result = MagicMock()
        if "`metadata_link`" in sql:
            result.result_rows = link_rows
            return result
        for slug, records in meta_rows_by_slug.items():
            if f"`meta_{slug}`" in sql:
                if isinstance(records, Exception):
                    raise records
                select = sql.split(" FROM (")[0][len("SELECT "):]
                cols = [c.strip().strip("`") for c in select.split(",")]
                result.result_rows = [tuple(r.get(c) for c in cols) for r in records]
                return result
        result.result_rows = []
        return result

    client.query.side_effect = query_side_effect
    return client


def _make_cacher(link_rows, meta_rows_by_slug):
    with patch('metranova.cachers.dynamic_metadata.ClickHouseConnector') as mock_connector:
        mock_connector.return_value.client = _mock_client(link_rows, meta_rows_by_slug)
        with patch.dict(os.environ, {'DYNAMIC_METADATA_CACHER_REFRESH_INTERVAL': '0'}):
            return DynamicMetadataCacher()


def _msg(fields=None, tags=None):
    return {"fields": fields or {}, "tags": tags or {}}


class TestHelpers(unittest.TestCase):
    def test_normalize_value(self):
        self.assertEqual(normalize_value("::ffff:10.0.0.1"), "10.0.0.1")
        self.assertEqual(normalize_value(IPv6Address("::ffff:10.0.0.1")), "10.0.0.1")
        self.assertEqual(normalize_value("2001:DB8:0::1"), "2001:db8::1")
        self.assertEqual(normalize_value(IPv4Address("1.2.3.4")), "1.2.3.4")
        self.assertEqual(normalize_value(7), "7")
        self.assertIsNone(normalize_value(None))

    def test_quote_identifier_escapes_backticks(self):
        self.assertEqual(quote_identifier("a`b"), "`a\\`b`")


class TestDynamicMetadataCacherEq(unittest.TestCase):
    def setUp(self):
        links = [
            _link_row("link_flow__dev_ref", "device", "flow", [["device_name", "eq", "name"]], "dev_id", "dev_ref"),
            _link_row("link_flow__site_ref", "device", "flow",
                      [["site", "eq", "site"], ["router_ip", "eq", "loopback"]], "site_dev_id", "site_ref"),
        ]
        devices = [
            {"id": "r1", "ref": "r1__v1", "updated_at": T0, "name": "rtr1", "site": "A", "loopback": "10.0.0.1"},
            {"id": "r2", "ref": "r2__v1", "updated_at": T0, "name": "rtr2", "site": "B", "loopback": "10.0.0.2"},
            # same name as r3 -> tie; r4 has later updated_at
            {"id": "r3", "ref": "r3__v1", "updated_at": T0, "name": "dup", "site": None, "loopback": None},
            {"id": "r4", "ref": "r4__v2", "updated_at": T1, "name": "dup", "site": None, "loopback": None},
            # same updated_at tie -> highest id wins
            {"id": "a", "ref": "a__v1", "updated_at": T0, "name": "tie", "site": None, "loopback": None},
            {"id": "b", "ref": "b__v1", "updated_at": T0, "name": "tie", "site": None, "loopback": None},
        ]
        self.cacher = _make_cacher(links, {"device": devices})

    def test_links_for(self):
        self.assertEqual(
            sorted(link.ref_name for link in self.cacher.links_for("flow")),
            ["dev_ref", "site_ref"],
        )
        self.assertEqual(self.cacher.links_for("other"), [])

    def test_eq_match_from_fields_and_tags(self):
        self.assertEqual(self.cacher.resolve("link_flow__dev_ref", _msg({"device_name": "rtr1"})), ("r1", "r1__v1"))
        self.assertEqual(self.cacher.resolve("link_flow__dev_ref", _msg(tags={"device_name": "rtr2"})), ("r2", "r2__v1"))

    def test_and_across_clauses_with_ip_normalization(self):
        link = "link_flow__site_ref"
        self.assertEqual(self.cacher.resolve(link, _msg({"site": "A", "router_ip": "::ffff:10.0.0.1"})), ("r1", "r1__v1"))
        self.assertIsNone(self.cacher.resolve(link, _msg({"site": "B", "router_ip": "10.0.0.1"})))
        self.assertIsNone(self.cacher.resolve(link, _msg({"site": "A"})))

    def test_unmatched_returns_none(self):
        self.assertIsNone(self.cacher.resolve("link_flow__dev_ref", _msg({"device_name": "nope"})))
        self.assertIsNone(self.cacher.resolve("unknown_link", _msg({"device_name": "rtr1"})))

    def test_ties_prefer_latest_updated_at_then_highest_id(self):
        self.assertEqual(self.cacher.resolve("link_flow__dev_ref", _msg({"device_name": "dup"})), ("r4", "r4__v2"))
        self.assertEqual(self.cacher.resolve("link_flow__dev_ref", _msg({"device_name": "tie"})), ("b", "b__v1"))

    def test_meta_query_selects_only_referenced_fields_once(self):
        client = self.cacher.cache.client
        meta_queries = [c.args[0] for c in client.query.call_args_list if "`meta_device`" in c.args[0]]
        self.assertEqual(len(meta_queries), 1)
        self.assertTrue(meta_queries[0].startswith(
            "SELECT `id`, `ref`, `updated_at`, `name`, `site`, `loopback` FROM ("))

    def test_failed_reload_keeps_previous_index(self):
        self.cacher.cache.client.query.side_effect = RuntimeError("boom")
        self.cacher.prime()
        self.assertEqual(self.cacher.resolve("link_flow__dev_ref", _msg({"device_name": "rtr1"})), ("r1", "r1__v1"))
        self.assertEqual(len(self.cacher.links_for("flow")), 2)

    def test_lookup_delegates_to_resolve(self):
        self.assertEqual(self.cacher.lookup("link_flow__dev_ref", _msg({"device_name": "rtr1"})), ("r1", "r1__v1"))
        self.assertIsNone(self.cacher.lookup("link_flow__dev_ref", "rtr1"))


class TestDynamicMetadataCacherPrefix(unittest.TestCase):
    def setUp(self):
        links = [
            _link_row("link_flow__net_ref", "net", "flow", [["src_ip", "in_prefix", "prefixes"]], "net_id", "net_ref"),
            _link_row("link_flow__vrf_net_ref", "net", "flow",
                      [["dst_ip", "in_prefix", "cidr"], ["vrf", "eq", "vrf"]], "vrf_net_id", "vrf_net_ref"),
        ]
        nets = [
            {"id": "n8", "ref": "n8__v1", "updated_at": T0, "prefixes": ["10.0.0.0/8", "not-a-cidr"],
             "cidr": "10.0.0.0/8", "vrf": "blue"},
            {"id": "n16", "ref": "n16__v1", "updated_at": T0, "prefixes": ["10.1.0.0/16"],
             "cidr": "10.1.0.0/16", "vrf": "red"},
            {"id": "n6", "ref": "n6__v1", "updated_at": T0, "prefixes": ["2001:db8::/32"],
             "cidr": "2001:db8::/32", "vrf": "blue"},
            {"id": "n6b", "ref": "n6b__v1", "updated_at": T0, "prefixes": ["2001:db8:1::/48"],
             "cidr": None, "vrf": "blue"},
            {"id": "v6all", "ref": "v6all__v1", "updated_at": T0, "prefixes": ["::/0"],
             "cidr": None, "vrf": None},
            {"id": "mapped", "ref": "mapped__v1", "updated_at": T0, "prefixes": "::ffff:192.168.0.0/112",
             "cidr": None, "vrf": None},
        ]
        self.cacher = _make_cacher(links, {"net": nets})

    def resolve(self, link, **fields):
        return self.cacher.resolve(link, _msg(fields))

    def test_ipv4_longest_prefix_match(self):
        link = "link_flow__net_ref"
        self.assertEqual(self.resolve(link, src_ip="10.1.2.3"), ("n16", "n16__v1"))
        self.assertEqual(self.resolve(link, src_ip="10.2.0.1"), ("n8", "n8__v1"))
        self.assertEqual(self.resolve(link, src_ip=IPv4Address("10.2.0.1")), ("n8", "n8__v1"))

    def test_ipv4_mapped_data_address_matches_v4_prefix(self):
        link = "link_flow__net_ref"
        self.assertEqual(self.resolve(link, src_ip="::ffff:10.1.2.3"), ("n16", "n16__v1"))
        self.assertEqual(self.resolve(link, src_ip=IPv6Address("::ffff:10.2.0.1")), ("n8", "n8__v1"))
        # mapped meta prefix is normalized to 192.168.0.0/16
        self.assertEqual(self.resolve(link, src_ip="192.168.3.4"), ("mapped", "mapped__v1"))

    def test_ipv6_longest_prefix_match(self):
        link = "link_flow__net_ref"
        self.assertEqual(self.resolve(link, src_ip="2001:db8:1::5"), ("n6b", "n6b__v1"))
        self.assertEqual(self.resolve(link, src_ip="2001:db8:2::5"), ("n6", "n6__v1"))
        self.assertEqual(self.resolve(link, src_ip="2002::1"), ("v6all", "v6all__v1"))

    def test_ipv6_default_route_does_not_match_ipv4(self):
        self.assertIsNone(self.resolve("link_flow__net_ref", src_ip="11.0.0.1"))

    def test_unmatched_or_invalid_ip_returns_none(self):
        self.assertIsNone(self.resolve("link_flow__net_ref", src_ip="not-an-ip"))
        self.assertIsNone(self.resolve("link_flow__net_ref"))

    def test_parent_fallback_when_eq_fails_at_most_specific_prefix(self):
        link = "link_flow__vrf_net_ref"
        self.assertEqual(self.resolve(link, dst_ip="10.1.2.3", vrf="red"), ("n16", "n16__v1"))
        self.assertEqual(self.resolve(link, dst_ip="10.1.2.3", vrf="blue"), ("n8", "n8__v1"))
        self.assertIsNone(self.resolve(link, dst_ip="10.1.2.3", vrf="green"))
        self.assertIsNone(self.resolve(link, dst_ip="10.1.2.3"))


if __name__ == '__main__':
    unittest.main()
