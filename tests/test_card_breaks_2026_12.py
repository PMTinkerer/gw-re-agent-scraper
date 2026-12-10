"""Firecrawl's single-backslash line breaks (from 2026-12-10).

Weekday run 48524200933 stopped on the first Biddeford summary page with
"Unparsed Active result card footer". The page was unchanged; Firecrawl now
writes the in-card line break as one backslash and a newline instead of two.
The retained page is replayed here.
"""

import json
from pathlib import Path

from src.incremental_cards import parse_active_cards
from src.maine_parser import parse_search_cards

FIXTURES = Path(__file__).parent / "fixtures"
NEW = FIXTURES / "biddeford-active-cards-2026-12-10.json"
OLD = FIXTURES / "biddeford-active-cards-2026-11-06.json"


def page(path):
    return json.loads(path.read_text())["markdown"]


def test_saved_single_backslash_page_reads_every_card():
    markdown = page(NEW)
    assert "\\\\\n" not in markdown  # really the new spelling
    cards = parse_active_cards(markdown)
    assert len(cards) == markdown.count("Brought to you by") == 24
    assert len({c["detail_url"] for c in cards}) == 24
    assert cards[0]["address"] == "20 Sea Spray Drive"
    assert cards[0]["list_price"] == 5499000
    assert (cards[0]["beds"], cards[0]["baths"], cards[0]["sqft"]) == (3, 5, 3490)


def test_both_spellings_give_identical_cards():
    old = page(OLD)
    assert parse_active_cards(old.replace("\\\\\n", "\\\n")) == parse_active_cards(old)


def test_legacy_parser_accepts_both_spellings():
    br2 = "\\\\\n\\\\\n"
    card = (
        "$500,000 Closed" + br2 + "**1 Main St** **Wells, ME 04090**" + br2
        + "3 Beds" + br2 + "2 Baths" + br2 + "1,500 sqft" + br2
        + "Brought to you by Office](https://mainelistings.com/listings/ME/Wells/04090/1/x/1)"
    )
    single = card.replace("\\\\\n", "\\\n")
    old_cards = parse_search_cards(card, status="Closed")
    assert len(old_cards) == 1
    assert parse_search_cards(single, status="Closed") == old_cards
