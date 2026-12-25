"""Read a single RSS, Atom or flat sitemap snapshot without fetching any links."""

from collections.abc import Callable
from hashlib import sha256
from xml.etree import ElementTree as ET

from pydantic import BaseModel, Field

from .feeds import Batch

_ATOM = "{http://www.w3.org/2005/Atom}"
_MAP = "{http://www.sitemaps.org/schemas/sitemap/0.9}"
_MAX_ENTRIES = 4096
_MAX_CHANGES = 256


class Article(BaseModel):
    """Newly observed link. Treat the optional publisher title as untrusted text."""

    url: str = Field(max_length=2048)
    title: str | None = Field(max_length=512)


class _Cursor(BaseModel):
    seen: list[str] = Field(max_length=2 * _MAX_ENTRIES)


class _NoDTD(ET.TreeBuilder):
    def doctype(self, name, pubid, system):
        raise ValueError("Article feeds cannot contain a DTD or declared entities.")


def _entries(body: bytes) -> tuple[str, list[ET.Element]]:
    try:
        root = ET.fromstring(
            body.decode("utf-8-sig"), parser=ET.XMLParser(target=_NoDTD())
        )
    except (ET.ParseError, UnicodeError):
        raise ValueError("Expected well-formed UTF-8 XML.") from None
    if (
        root.tag == "rss"
        and root.get("version") == "2.0"
        and len(root.findall("channel")) == 1
    ):
        return "rss", root.findall("channel/item")
    if root.tag == _ATOM + "feed":
        return "atom", root.findall(_ATOM + "entry")
    if root.tag in {_MAP + "urlset", "urlset"}:
        namespace = _MAP if root.tag.startswith(_MAP) else ""
        return namespace, root.findall(namespace + "url")
    raise ValueError("Use RSS 2.0, Atom or a flat sitemap urlset.")


def _entry(kind: str, item: ET.Element) -> tuple[str, str, str | None]:
    if kind == "rss":
        title = item.findtext("title")
        identity = item.findtext("guid")
        link = item.findtext("link")
    elif kind == "atom":
        title = item.findtext(_ATOM + "title")
        identity = item.findtext(_ATOM + "id")
        link = next(
            (
                node.get("href")
                for node in item.findall(_ATOM + "link")
                if node.get("rel", "alternate") == "alternate"
            ),
            None,
        )
    else:
        title = identity = None
        link = item.findtext(kind + "loc")
    url = (link or "").strip()
    if not url:
        raise ValueError("An article entry is missing its link.")
    return (identity or "").strip() or url, url, (title or "").strip()[:512] or None


def changes(
    body: bytes, cursor: str | None, accept: Callable[[str], bool]
) -> Batch | None:
    kind, entries = _entries(body)
    if len(entries) > _MAX_ENTRIES:
        raise ValueError("Article snapshot exceeds 4096 entries.")
    items: dict[str, Article] = {}
    for entry in entries:
        identity, url, title = _entry(kind, entry)
        if accept(url):
            key = sha256(identity.encode()).hexdigest()
            items.setdefault(key, Article(url=url, title=title))

    previous = _Cursor.model_validate_json(cursor).seen if cursor is not None else []
    known = set(previous)
    events: dict[str, Article] = {}
    current = set(items)
    if cursor is not None:
        for key, item in items.items():
            if key not in known:
                if len(events) == _MAX_CHANGES:
                    # Don't acknowledge unreported entries. Drain the rest on
                    # subsequent reads while they remain visible in the source.
                    current.remove(key)
                else:
                    events[key] = item
    # Protect every current key and a bounded tail of disappeared entries.
    # Sorting only the current set makes reordered snapshots a no-op.
    missing = [key for key in previous if key not in current]
    seen = missing[-_MAX_ENTRIES:] + sorted(current)
    if cursor is not None and seen == previous:
        return None
    return Batch(_Cursor(seen=seen).model_dump_json(), events)
