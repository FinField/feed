#!/usr/bin/env python3
"""Bulk-publish the core history pack for all SEC reporters — nothing stays local.

Streams the SEC companyfacts.zip (20k+ companies), reduces each company to the
core *history* pack (``finscrapers.sec_bulk.core_history_facts``: per core
concept and unit the trailing 8 fiscal quarters, the trailing 8 fiscal-year
durations and the trailing 8 instant dates), signs each new fact as a finfact
record, and appends it to the sharded feed in a FinField/feed working copy.
The caller pushes the repo and deletes the working copy and the zip: the data
then lives on GitHub / finfield.github.io / 5mart.ml and replicates
node-to-node, not on this machine.

Append-only and idempotent per identity, not just per CID. A fact is new only
when its (entity, concept, unit, period start, period end) is not in the feed
yet. Filing tags (fy/fp: a comparative carries the later filing's tags) and
``source.fetched`` (the ingest date) are not identity, so re-ingesting an
observation the 2026-07-06 bootstrap already holds never mints a second record
for the same period. A restated value on a period already in the feed is
counted and skipped; the existing record stays. Entity records are keyed by
ticker. Unit is part of the identity because SEC reports some concepts in
several currencies for the same period, and the bootstrap keeps one record per
unit.

Usage:
    python3 tools/bulk_publish.py <companyfacts.zip> <feed-repo-dir>
        [--tickers company_tickers.json] [--limit N] [--dry-run]

``--dry-run`` reads the existing shards and reports what would be appended,
per concept and per period, without signing or writing anything (no key, no
knitweb needed); with finknit installed it applies the same fact gate as
signing, so its error count matches the publish run. Needs ``finfacts`` + ``finscrapers``; publishing also needs
``finknit`` + ``knitweb`` (see tools/README.md).
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from collections import Counter, defaultdict
from datetime import date
from pathlib import Path
from typing import Callable, Optional

from finfacts.model import Entity, FactSet
from finscrapers.sec_bulk import MAX_QUARTER_DAYS, core_history_facts, iter_bulk

KIND_FACT = "finfact-record"
KIND_ENTITY = "finfield-entity"
MIN_QUARTERS = 4  # a TTM window sums four contiguous quarters (FinField/feed#1)
KINDS = ("quarter", "annual", "instant")


def period_kind(start: Optional[str], end: str) -> str:
    """instant, quarter (<= MAX_QUARTER_DAYS) or annual (any longer duration)."""
    if not start:
        return "instant"
    try:
        days = (date.fromisoformat(end) - date.fromisoformat(start)).days
    except ValueError:
        return "other"
    return "quarter" if 0 < days <= MAX_QUARTER_DAYS else "annual"


def end_quarter(end: str) -> str:
    """Calendar quarter of a period end, e.g. 2025-09-27 -> 2025Q3."""
    return f"{end[:4]}Q{(int(end[5:7]) - 1) // 3 + 1}"


def record_identity(rec: dict) -> tuple:
    """(entity, concept, unit, start, end) of a published finfact record."""
    p = rec["period"]
    return (rec["entity"], rec["concept"], rec["unit"], p.get("start") or None, p["end"])


def fact_identity(f) -> tuple:
    """The same identity for a FinFact before it is woven."""
    return (f.entity_id, f.concept, f.unit, f.period.start or None, f.period.end)


class FeedIndex:
    """Read-only identity index over the shards of a feed working copy."""

    def __init__(self) -> None:
        self.facts: dict[tuple, tuple[int, int]] = {}  # identity -> (value, scale)
        self.tickers: set[str] = set()

    @classmethod
    def load(cls, repo_dir: Path) -> "FeedIndex":
        idx = cls()
        for shard in sorted((Path(repo_dir) / "feed").glob("records-*.jsonl")):
            with shard.open() as fh:
                for line in fh:
                    if line.strip():
                        idx.add_record(json.loads(line))
        return idx

    def add_record(self, rec: dict) -> None:
        if rec.get("kind") == KIND_FACT:
            self.facts.setdefault(record_identity(rec), (rec["value"], rec["scale"]))
        elif rec.get("kind") == KIND_ENTITY:
            self.tickers.add(rec["ticker"])

    def split(self, facts) -> tuple[list, list, list]:
        """(new, present, restated): present = same identity and value already
        in the feed; restated = same identity, different value (skipped)."""
        new, present, restated = [], [], []
        for f in facts:
            have = self.facts.get(fact_identity(f))
            if have is None:
                new.append(f)
            elif have == (f.value, f.scale):
                present.append(f)
            else:
                restated.append(f)
        return new, present, restated

    def quarter_coverage(self) -> Counter:
        """concept -> entities with >= MIN_QUARTERS distinct quarterly periods (in one unit)."""
        spans: Counter = Counter()
        for entity, concept, unit, start, end in self.facts:
            if period_kind(start, end) == "quarter":
                spans[(entity, concept, unit)] += 1
        covered = {(e, c) for (e, c, _), n in spans.items() if n >= MIN_QUARTERS}
        return Counter(c for _, c in covered)


def load_ticker_map(path: Optional[Path] = None) -> dict[int, str]:
    """cik -> composite ticker from SEC company_tickers.json (a local copy, or fetched once)."""
    if path is None:
        from finscrapers.http import get
        from finscrapers.sec_edgar import TICKER_MAP_URL

        data = json.loads(get(TICKER_MAP_URL))
    else:
        data = json.loads(Path(path).read_text())
    out: dict[int, str] = {}
    for v in data.values():  # first listing per CIK wins (primary class)
        out.setdefault(int(v["cik_str"]), f"{v['ticker'].upper()} US")
    return out


def run(
    zip_path: Path,
    repo_dir: Path,
    tickers: dict[int, str],
    fetched: str,
    publisher=None,
    limit: int = 0,
    log: Callable[[str], None] = print,
) -> dict:
    """Reduce every tickered company to its history pack and append what is new.

    ``publisher=None`` is the dry run: the same plan is computed and counted,
    nothing is signed or written.
    """
    index = FeedIndex.load(repo_dir)
    before = index.quarter_coverage()
    by_concept: Counter = Counter()  # (concept, kind | status) -> facts
    by_period: Counter = Counter()  # (end quarter, kind) -> new facts
    stats: Counter = Counter()
    known = publisher.store.known_cids() if publisher else None
    check = None
    if publisher:
        from knitweb.fabric.web import Web
    else:
        try:  # the dry run applies the gate weave_factset would, so it counts the same errors
            from finknit.plugin import check_fact as check
        except ImportError:
            pass

    t0 = time.time()
    for cik, doc in iter_bulk(zip_path):
        ticker = tickers.get(cik)
        if ticker is None:
            stats["skipped"] += 1  # funds/trusts without a listed ticker
            continue
        tc = time.time()
        try:
            entity = Entity(ticker=ticker, name=doc.get("entityName", ""), cik=str(cik))
            fs = core_history_facts(entity, doc, fetched)
            new, present, restated = index.split(fs.facts)
            new_entity = bool(new) and ticker not in index.tickers
            for f in new if check else ():
                check(f)
            if publisher and new:
                result = publisher.kw.weave_factset(FactSet(entity=entity, facts=new), Web())
                records = [
                    a.record
                    for a in result["attestations"]
                    if new_entity or a.record["kind"] != KIND_ENTITY
                ]
                stats["records"] += publisher.publish_records(records, known=known)
        except Exception as exc:
            stats["errors"] += 1
            log(f"ERROR CIK{cik} {ticker}: {exc!r}")
            continue
        for f in new:
            kind = period_kind(f.period.start, f.period.end)
            index.facts[fact_identity(f)] = (f.value, f.scale)
            by_concept[(f.concept, kind)] += 1
            by_period[(end_quarter(f.period.end), kind)] += 1
        for f in present:
            by_concept[(f.concept, "present")] += 1
        for f in restated:
            by_concept[(f.concept, "restated")] += 1
        if new_entity:
            index.tickers.add(ticker)
            stats["new_entities"] += 1
        stats["new"] += len(new)
        stats["present"] += len(present)
        stats["restated"] += len(restated)
        stats["companies"] += 1
        if time.time() - tc > 10:
            log(f"SLOW CIK{cik} {ticker}: {time.time() - tc:.0f}s, {len(fs.facts)} facts")
        if stats["companies"] % 1000 == 0:
            log(f"{stats['companies']} companies, {stats['new']} new facts, {time.time() - t0:.0f}s")
        if limit and stats["companies"] >= limit:
            break
    stats["seconds"] = int(time.time() - t0)
    return {
        "stats": stats,
        "by_concept": by_concept,
        "by_period": by_period,
        "coverage_before": before,
        "coverage_after": index.quarter_coverage(),
    }


def format_report(result: dict, dry_run: bool) -> str:
    """Counts per concept and per period end (calendar quarter), plus the
    issue's metric: entities with >= 4 quarterly periods per concept."""
    by_c, by_p = result["by_concept"], result["by_period"]
    before, after = result["coverage_before"], result["coverage_after"]
    cols = KINDS + ("present", "restated")
    lines = [
        f"{'concept':<62}" + "".join(f"{c:>10}" for c in cols) + f"{'>=4Q before':>12}{'after':>8}"
    ]
    concepts = sorted({c for c, _ in by_c} | set(before) | set(after))
    for concept in concepts:
        lines.append(
            f"{concept:<62}"
            + "".join(f"{by_c[(concept, c)]:>10}" for c in cols)
            + f"{before[concept]:>12}{after[concept]:>8}"
        )
    lines += ["", f"{'period end':<12}" + "".join(f"{k:>10}" for k in KINDS)]
    for quarter in sorted({q for q, _ in by_p}):
        lines.append(f"{quarter:<12}" + "".join(f"{by_p[(quarter, k)]:>10}" for k in KINDS))
    s = result["stats"]
    verb = "would append" if dry_run else "appended"
    lines += [
        "",
        f"{'DRY RUN: ' if dry_run else ''}{s['companies']} companies, {verb} {s['new']} facts"
        f" + {s['new_entities']} entity records; {s['present']} already in the feed,"
        f" {s['restated']} restated values skipped; {s['skipped']} untickered,"
        f" {s['errors']} errors, {s['seconds']}s",
    ]
    if not dry_run:
        lines.append(f"records written: {s['records']}")
    return "\n".join(lines)


def open_publisher(repo_dir: Path):
    """The feed's own publisher; exits rather than sign an existing feed with another key."""
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import publish

    manifest = Path(repo_dir) / "feed" / "MANIFEST.json"
    if manifest.exists():
        want = json.loads(manifest.read_text())["publisher"]
        if not publish.DEFAULT_KEY.exists():  # Publisher would mint a fresh key
            sys.exit(f"no publisher key at {publish.DEFAULT_KEY}; this feed is signed by {want}")
        pub = publish.Publisher(repo_dir)
        if pub.kw.address != want:
            sys.exit(f"key {publish.DEFAULT_KEY} is {pub.kw.address}; this feed is signed by {want}")
        return pub
    return publish.Publisher(repo_dir)


def main(argv: Optional[list] = None) -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("zip_path", type=Path)
    ap.add_argument("repo_dir", type=Path)
    ap.add_argument("--limit", type=int, default=0, help="stop after N companies (smoke test)")
    ap.add_argument("--tickers", type=Path, help="local SEC company_tickers.json (default: fetch it)")
    ap.add_argument(
        "--dry-run",
        action="store_true",
        help="report counts per concept and period; sign and write nothing",
    )
    args = ap.parse_args(argv)

    tickers = load_ticker_map(args.tickers)
    publisher = None if args.dry_run else open_publisher(args.repo_dir)
    log = lambda msg: print(msg, flush=True)  # noqa: E731
    result = run(
        args.zip_path, args.repo_dir, tickers, date.today().isoformat(),
        publisher=publisher, limit=args.limit, log=log,
    )
    print(format_report(result, dry_run=args.dry_run))
    if publisher is not None:
        head = publisher.commit()
        print(f"head root={head['root'][:20]}… length={head['length']} publisher={publisher.kw.address}")


if __name__ == "__main__":
    main()
