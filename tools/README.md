# Feed tooling

`publish.py` holds the FeedStore/Publisher (sharded log, signed head, relay announce, serve), from the archived `FinField/finfield` monolith, final state incl. the O(n) feed-rebuild fix for Knitweb/pulse#338. `bulk_publish.py` streams the SEC companyfacts.zip, reduces every tickered reporter to the core **history** pack (`finscrapers.sec_bulk.core_history_facts`: trailing 8 quarters + 8 fiscal-year durations + 8 instant dates per concept, FinField/feed#1) and appends signed records. It appends only facts whose (entity, concept, unit, period start, period end) is not in the feed yet. Entity records are keyed by ticker, so re-runs and the 2026-07-06 bootstrap rows never duplicate.

Both run on the modular packages (the monolith import path still works for `publish.py`):

```
pip install "finfacts @ git+https://github.com/FinField/facts" "finscrapers @ git+https://github.com/FinField/scrapers" \
            "finknit @ git+https://github.com/FinField/knit" "knitweb @ git+https://github.com/knitweb/pulse"
python3 tools/bulk_publish.py companyfacts.zip . --tickers company_tickers.json --dry-run   # counts only, writes/signs nothing
FINFIELD_KEY=~/.finfield/publisher.key python3 tools/bulk_publish.py companyfacts.zip . --tickers company_tickers.json
```

The publish run refuses a key whose address differs from `feed/MANIFEST.json`'s publisher. Tests: `pytest -q tests`.
