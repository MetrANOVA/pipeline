"""Cacher that resolves dynamic metadata links (meta_<slug> -> data_<slug>).

Links are defined via the admin API and stored in ``metranova.metadata_link``. Each link
describes how a data row is matched to a metadata record through a list of AND-ed clauses
``[data_field, op, meta_field]`` where op is ``eq`` or ``in_prefix``.
"""
import datetime
import ipaddress
import json
import logging
import os
import threading
import time
from dataclasses import dataclass, field
from typing import Any, List, Optional

import pytricia

from metranova.cachers.base import BaseCacher
from metranova.connectors.clickhouse import ClickHouseConnector

logger = logging.getLogger(__name__)

DATABASE = "metranova"
LINK_TABLE = "metadata_link"
OP_EQ = "eq"
OP_IN_PREFIX = "in_prefix"
_BASE_META_COLUMNS = ("id", "ref", "updated_at")


@dataclass(frozen=True)
class MetadataLink:
    id: str
    meta_slug: str
    data_slug: str
    match: tuple = field(default_factory=tuple)  # tuple of (data_field, op, meta_field)
    id_name: str = ""
    ref_name: str = ""
    id_column_created: bool = False

    @property
    def eq_clauses(self) -> list:
        return [(d, m) for d, op, m in self.match if op == OP_EQ]

    @property
    def prefix_clause(self) -> Optional[tuple]:
        for d, op, m in self.match:
            if op == OP_IN_PREFIX:
                return (d, m)
        return None

    @property
    def meta_fields(self) -> list:
        return [m for _, _, m in self.match]


def quote_identifier(name: str) -> str:
    return "`" + str(name).replace("\\", "\\\\").replace("`", "\\`") + "`"


def _to_ip(value: Any):
    """Return an ipaddress object (IPv4-mapped IPv6 converted to IPv4) or None."""
    if isinstance(value, (ipaddress.IPv4Address, ipaddress.IPv6Address)):
        ip = value
    elif isinstance(value, str):
        try:
            ip = ipaddress.ip_address(value.strip())
        except ValueError:
            return None
    else:
        return None
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        return ip.ipv4_mapped
    return ip


def normalize_value(value: Any) -> Optional[str]:
    """Normalize a value for equality matching on both the data and meta side."""
    if value is None:
        return None
    ip = _to_ip(value)
    if ip is not None:
        return str(ip)
    return str(value)


def _to_network(value: Any):
    """Parse a CIDR into an ipaddress network, converting IPv4-mapped IPv6 prefixes to IPv4."""
    if value is None:
        return None
    try:
        net = ipaddress.ip_network(str(value).strip(), strict=False)
    except ValueError:
        return None
    if isinstance(net, ipaddress.IPv6Network) and net.prefixlen >= 96:
        mapped = net.network_address.ipv4_mapped
        if mapped is not None:
            net = ipaddress.IPv4Network((mapped, net.prefixlen - 96), strict=False)
    return net


def get_data_field(msg: dict, name: str) -> Any:
    """Resolve a data field from msg['fields'] then msg['tags'] (first non-None)."""
    value = (msg.get("fields") or {}).get(name)
    if value is None:
        value = (msg.get("tags") or {}).get(name)
    return value


def _preference_key(candidate: tuple):
    """Sort key for (eq_key, id, ref, updated_at) candidates: latest updated_at, then highest id."""
    _, rid, _, updated_at = candidate
    if updated_at is None:
        updated_at = datetime.datetime.min
    return (updated_at, str(rid))


class LinkIndex:
    """Lookup structure for a single link."""

    def __init__(self, link: MetadataLink):
        self.link = link
        self.eq_clauses = link.eq_clauses
        self.prefix_clause = link.prefix_clause
        self.eq_index: dict = {}
        # IPv4 and IPv6 are kept in separate tries: pytricia treats /0 prefixes as matching
        # both families and makes ::/0 the parent of IPv4 prefixes in a single 128-bit trie.
        self.tries = {4: pytricia.PyTricia(32), 6: pytricia.PyTricia(128)}

    def build(self, records: list) -> "LinkIndex":
        meta_eq_fields = [m for _, m in self.eq_clauses]
        prefix_lists: dict = {4: {}, 6: {}}
        for rec in records:
            rid, ref = rec.get("id"), rec.get("ref")
            if rid is None or ref is None:
                continue
            eq_key = tuple(normalize_value(rec.get(m)) for m in meta_eq_fields)
            if any(v is None for v in eq_key):
                continue
            candidate = (eq_key, rid, ref, rec.get("updated_at"))
            if self.prefix_clause is None:
                existing = self.eq_index.get(eq_key)
                if existing is not None:
                    logger.debug(f"Link {self.link.id}: multiple meta records for key {eq_key}: {existing[1]}, {rid}")
                    if _preference_key(candidate) <= _preference_key(existing):
                        continue
                self.eq_index[eq_key] = candidate
                continue

            cidrs = rec.get(self.prefix_clause[1])
            if cidrs is None:
                continue
            if isinstance(cidrs, (str, bytes)) or not hasattr(cidrs, "__iter__"):
                cidrs = [cidrs]
            for cidr in cidrs:
                net = _to_network(cidr)
                if net is None:
                    logger.debug(f"Link {self.link.id}: skipping invalid CIDR {cidr!r} on meta record {rid}")
                    continue
                prefix_lists[net.version].setdefault(str(net), []).append(candidate)

        for version, nets in prefix_lists.items():
            for net, candidates in nets.items():
                candidates.sort(key=_preference_key, reverse=True)
                if len(candidates) > 1:
                    logger.debug(f"Link {self.link.id}: {len(candidates)} meta records for prefix {net}")
                self.tries[version][net] = candidates
        return self

    def resolve(self, msg: dict) -> Optional[tuple]:
        eq_key = tuple(normalize_value(get_data_field(msg, d)) for d, _ in self.eq_clauses)
        if any(v is None for v in eq_key):
            return None
        if self.prefix_clause is None:
            hit = self.eq_index.get(eq_key)
            return (hit[1], hit[2]) if hit else None

        ip = _to_ip(get_data_field(msg, self.prefix_clause[0]))
        if ip is None:
            return None
        trie = self.tries[ip.version]
        try:
            prefix = trie.get_key(str(ip))
        except (KeyError, ValueError):
            return None
        while prefix is not None:
            for cand_key, rid, ref, _ in trie[prefix]:
                if cand_key == eq_key:
                    return (rid, ref)
            prefix = trie.parent(prefix)
        return None


class DynamicMetadataCacher(BaseCacher):
    """Caches metadata records for each link in metranova.metadata_link.

    Environment variables:
        DYNAMIC_METADATA_CACHER_REFRESH_INTERVAL - seconds between refreshes (default 600, 0 disables)
    """

    def __init__(self):
        super().__init__()
        self.logger = logger
        self.prime_lock = threading.Lock()
        self._state_lock = threading.Lock()
        self._links_by_data_slug: dict = {}
        self._indexes: dict = {}
        self.cache = ClickHouseConnector()
        self.cache_refresh_interval = int(os.getenv("DYNAMIC_METADATA_CACHER_REFRESH_INTERVAL", "600"))
        self.start_refresh_thread()

    # Public API

    def links_for(self, data_slug: str) -> List[MetadataLink]:
        with self._state_lock:
            return list(self._links_by_data_slug.get(data_slug, ()))

    def resolve(self, link_id: str, msg: dict) -> Optional[tuple]:
        with self._state_lock:
            index = self._indexes.get(link_id)
        if index is None or msg is None:
            return None
        try:
            return index.resolve(msg)
        except Exception as e:
            self.logger.debug(f"Error resolving link {link_id}: {e}")
            return None

    def lookup(self, table, key) -> Optional[tuple]:
        if table is None or not isinstance(key, dict):
            return None
        return self.resolve(table, key)

    def lookup_list(self, table, keys: List) -> List:
        return [self.lookup(table, k) for k in (keys or [])]

    # Loading

    def prime(self):
        with self.prime_lock:
            if self.cache is None or getattr(self.cache, "client", None) is None:
                self.logger.debug("ClickHouse client not available, skipping dynamic metadata priming")
                return
            try:
                links = self.load_links()
            except Exception as e:
                self.logger.error(f"Failed to load metadata links, keeping previous cache: {e}")
                return

            with self._state_lock:
                previous = self._indexes
                previous_links = {i.link.id: i.link for i in previous.values()}

            by_meta: dict = {}
            for link in links:
                by_meta.setdefault(link.meta_slug, []).append(link)

            indexes = {}
            for meta_slug, meta_links in by_meta.items():
                fields = []
                for link in meta_links:
                    for f in link.meta_fields:
                        if f not in fields and f not in _BASE_META_COLUMNS:
                            fields.append(f)
                try:
                    records = self.load_meta_records(meta_slug, fields)
                except Exception as e:
                    self.logger.error(f"Failed to load metadata records for meta_{meta_slug}, keeping previous index: {e}")
                    for link in meta_links:
                        if link.id in previous and previous_links.get(link.id) == link:
                            indexes[link.id] = previous[link.id]
                    continue
                for link in meta_links:
                    try:
                        indexes[link.id] = LinkIndex(link).build(records)
                    except Exception as e:
                        self.logger.error(f"Failed to build index for link {link.id}: {e}")
                        if link.id in previous and previous_links.get(link.id) == link:
                            indexes[link.id] = previous[link.id]

            links_by_data_slug: dict = {}
            for link in links:
                links_by_data_slug.setdefault(link.data_slug, []).append(link)

            with self._state_lock:
                self._links_by_data_slug = links_by_data_slug
                self._indexes = indexes
            self.logger.info(f"Loaded {len(links)} metadata links across {len(by_meta)} metadata types")

    def load_links(self) -> List[MetadataLink]:
        query = (
            "SELECT id, argMax(meta_slug, updated_at), argMax(data_slug, updated_at), "
            "argMax(match, updated_at), argMax(id_name, updated_at), argMax(ref_name, updated_at), "
            "argMax(id_column_created, updated_at) "
            f"FROM {quote_identifier(DATABASE)}.{quote_identifier(LINK_TABLE)} GROUP BY id ORDER BY id"
        )
        self.logger.debug(f"Executing query: {query}")
        result = self.cache.client.query(query)
        links = []
        for row in (result.result_rows if result else []) or []:
            link = self._parse_link(row)
            if link is not None:
                links.append(link)
        return links

    def _parse_link(self, row) -> Optional[MetadataLink]:
        link_id, meta_slug, data_slug, match_raw, id_name, ref_name, id_column_created = row[:7]
        try:
            raw = json.loads(match_raw) if isinstance(match_raw, (str, bytes)) else match_raw
            match = tuple((str(d), str(op), str(m)) for d, op, m in raw)
        except Exception as e:
            self.logger.warning(f"Skipping metadata link {link_id} with invalid match {match_raw!r}: {e}")
            return None
        ops = [op for _, op, _ in match]
        if not match or any(op not in (OP_EQ, OP_IN_PREFIX) for op in ops) or ops.count(OP_IN_PREFIX) > 1:
            self.logger.warning(f"Skipping metadata link {link_id} with unsupported match {match}")
            return None
        if not ref_name:
            self.logger.warning(f"Skipping metadata link {link_id} without ref_name")
            return None
        return MetadataLink(
            id=link_id,
            meta_slug=meta_slug,
            data_slug=data_slug,
            match=match,
            id_name=id_name,
            ref_name=ref_name,
            id_column_created=bool(id_column_created),
        )

    def build_meta_query(self, meta_slug: str, fields: List[str]) -> str:
        columns = ", ".join(quote_identifier(c) for c in list(_BASE_META_COLUMNS) + list(fields))
        table = f"{quote_identifier(DATABASE)}.{quote_identifier('meta_' + meta_slug)}"
        return (
            f"SELECT {columns} FROM ("
            f"SELECT {columns}, row_number() OVER (PARTITION BY id ORDER BY updated_at DESC, created_at DESC) AS _rn "
            f"FROM {table}) WHERE _rn = 1"
        )

    def load_meta_records(self, meta_slug: str, fields: List[str]) -> List[dict]:
        query = self.build_meta_query(meta_slug, fields)
        self.logger.debug(f"Executing query: {query}")
        start_time = time.time()
        result = self.cache.client.query(query)
        rows = (result.result_rows if result else []) or []
        names = list(_BASE_META_COLUMNS) + list(fields)
        self.logger.info(f"Loaded {len(rows)} records from meta_{meta_slug} in {time.time() - start_time:.2f}s")
        return [dict(zip(names, row)) for row in rows]
