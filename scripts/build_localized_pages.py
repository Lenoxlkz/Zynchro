#!/usr/bin/env python3
"""Generate stable, language-specific GitHub Pages URLs and share metadata."""

from __future__ import annotations

import argparse
import html
import re
from pathlib import Path


SITE_URL = "https://lenoxlkz.github.io/Zynchro/"
LOCALES = {
    "es": {
        "lang": "es-419",
        "og_locale": "es_419",
        "title": "Zynchro — salas compartidas, tres apps",
        "description": "Zynchro conecta Metrolist, BitChord y Mochy para escuchar la misma música al mismo tiempo, cada quien desde su app.",
    },
    "en": {
        "lang": "en",
        "og_locale": "en_US",
        "title": "Zynchro — shared rooms, three apps",
        "description": "Zynchro brings Metrolist, BitChord and Mochy together so you can listen to the same music at the same time, each from your own app.",
    },
    "pt": {
        "lang": "pt-PT",
        "og_locale": "pt_PT",
        "title": "Zynchro — salas partilhadas, três apps",
        "description": "O Zynchro junta o Metrolist, o BitChord e o Mochy para ouvires a mesma música ao mesmo tempo, cada um na sua app.",
    },
    "id": {
        "lang": "id-ID",
        "og_locale": "id_ID",
        "title": "Zynchro — ruang bersama, tiga aplikasi",
        "description": "Zynchro mempertemukan Metrolist, BitChord dan Mochy untuk mendengarkan musik yang sama pada saat yang sama, masing-masing dari aplikasinya.",
    },
    "ja": {
        "lang": "ja-JP",
        "og_locale": "ja_JP",
        "title": "Zynchro — 3つのアプリ、共有ルーム",
        "description": "ZynchroはMetrolist、BitChord、Mochyをつなぎ、それぞれのアプリから同じ音楽を同時に楽しめるようにします。",
    },
    "zh-Hans": {
        "lang": "zh-Hans",
        "og_locale": "zh_CN",
        "title": "Zynchro — 三个应用，一个共享房间",
        "description": "Zynchro把Metrolist、BitChord和Mochy连在一起，让每个人都能在自己的应用里同时听同一首歌。",
    },
    "zh-Hant": {
        "lang": "zh-Hant",
        "og_locale": "zh_TW",
        "title": "Zynchro — 三個應用程式，一個共享房間",
        "description": "Zynchro把Metrolist、BitChord和Mochy連在一起，讓每個人都能在自己的應用程式裡同時聽同一首歌。",
    },
}


def update_meta(document: str, attribute: str, key: str, value: str) -> str:
    tag_pattern = re.compile(
        rf'<meta\b(?=[^>]*\b{re.escape(attribute)}="{re.escape(key)}")[^>]*>',
        re.IGNORECASE,
    )
    match = tag_pattern.search(document)
    if not match:
        raise ValueError(f"Missing meta tag: {attribute}={key}")

    tag = match.group(0)
    escaped = html.escape(value, quote=True)
    tag, changed = re.subn(r'\bcontent="[^"]*"', f'content="{escaped}"', tag, count=1)
    if changed != 1:
        raise ValueError(f"Meta tag has no content attribute: {attribute}={key}")
    return document[: match.start()] + tag + document[match.end() :]


def build_page(template: str, code: str, locale: dict[str, str]) -> str:
    page_url = f"{SITE_URL}{code}/"
    document = re.sub(r'<html\s+lang="[^"]+"', f'<html lang="{locale["lang"]}"', template, count=1)
    document = update_meta(document, "name", "site-language", code)
    document = update_meta(document, "name", "description", locale["description"])
    document = update_meta(document, "property", "og:url", page_url)
    document = update_meta(document, "property", "og:locale", locale["og_locale"])
    document = update_meta(document, "property", "og:title", locale["title"])
    document = update_meta(document, "property", "og:description", locale["description"])
    document = update_meta(document, "name", "twitter:title", locale["title"])
    document = update_meta(document, "name", "twitter:description", locale["description"])

    title_pattern = re.compile(r"(<title\b[^>]*>).*?(</title>)", re.DOTALL | re.IGNORECASE)
    document, count = title_pattern.subn(
        lambda match: f"{match.group(1)}{html.escape(locale['title'])}{match.group(2)}",
        document,
        count=1,
    )
    if count != 1:
        raise ValueError("Missing title element")

    canonical_pattern = re.compile(
        r'(<link\b(?=[^>]*\brel="canonical")[^>]*\bhref=")[^"]*(")', re.IGNORECASE
    )
    document, count = canonical_pattern.subn(rf"\g<1>{page_url}\g<2>", document, count=1)
    if count != 1:
        raise ValueError("Missing canonical link")

    for asset in ("favicon.svg", "styles.css", "deploy-guide.css"):
        document = document.replace(f'href="{asset}"', f'href="../{asset}"')
    for asset in ("deploy-guide.js", "i18n.js"):
        document = document.replace(f'src="{asset}"', f'src="../{asset}"')
    return document


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--site", type=Path, default=Path("_site"), help="GitHub Pages artifact directory")
    args = parser.parse_args()

    repository = Path(__file__).resolve().parents[1]
    template = (repository / "index.html").read_text(encoding="utf-8")
    for code, locale in LOCALES.items():
        route = args.site / code
        route.mkdir(parents=True, exist_ok=True)
        (route / "index.html").write_text(build_page(template, code, locale), encoding="utf-8")


if __name__ == "__main__":
    main()
