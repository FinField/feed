"""bulk_publish: history pack, identity dedup against the existing feed, dry run.

Small fixtures only: a 3-company companyfacts.zip in the SEC shape, a local
company_tickers.json, and a seeded feed holding bootstrap-style records
(fetched 2026-07-06) that overlap the history.
"""
import json
import zipfile
from collections import Counter
from pathlib import Path

import pytest

import bulk_publish as bp

BOOT = "2026-07-06"
AUTHOR = "pls1adzrkahczs3yqcfeciuwwnnkbcmy3sbl6e"
RECORD_KEYS = {"author", "concept", "derived_from", "entity", "kind", "period", "scale", "source", "unit", "value"}
_Q = {"Q1": ("01-01", "03-31"), "Q2": ("04-01", "06-30"), "Q3": ("07-01", "09-30")}


def q_val(base, year, fp):
    return base + 10 * (year - 2000) + int(fp[1])


def sec_shape(years, base):
    """SEC companyfacts shape: standalone Q1-Q3, a 6-month YTD frame, the FY duration; no Q4 row."""
    obs = []
    for y in years:
        for fp, (s, e) in _Q.items():
            obs.append({"val": q_val(base, y, fp), "start": f"{y}-{s}", "end": f"{y}-{e}",
                        "fy": y, "fp": fp, "accn": f"{y}-{fp}"})
        obs.append({"val": 7, "start": f"{y}-01-01", "end": f"{y}-06-30", "fy": y, "fp": "Q2", "accn": f"{y}-Q2"})
        obs.append({"val": 4 * base, "start": f"{y}-01-01", "end": f"{y}-12-31", "fy": y, "fp": "FY",
                    "accn": f"{y}-FY"})
    return obs


AAA = {  # CIK 1: two fiscal years -> 6 quarters + 2 FY per duration concept
    "entityName": "Alpha Corp",
    "facts": {"us-gaap": {
        "Revenues": {"units": {"USD": sec_shape([2024, 2025], 1000)}},
        "NetIncomeLoss": {"units": {"USD": sec_shape([2024, 2025], 100)}},
        "Assets": {"units": {"USD": [{"val": 50 + i, "end": f"{2024 + i // 4}-{('03-31', '06-30', '09-30', '12-31')[i % 4]}",
                                      "fy": 2024, "fp": "Q1", "accn": f"a-{i}"} for i in range(4)]}},
    }},
}
BBB = {  # CIK 2: the source has only two quarters
    "entityName": "Beta Corp",
    "facts": {"us-gaap": {"Revenues": {"units": {"USD": sec_shape([2025], 500)[:2]}}}},
}
CCC = {"entityName": "Gamma Trust", "facts": {"us-gaap": {"Revenues": {"units": {"USD": sec_shape([2025], 9)}}}}}


def boot_record(concept, year, fp, value, unit="USD"):
    s, e = _Q[fp]
    return {"author": AUTHOR, "concept": concept, "derived_from": [], "entity": "ticker:AAA US",
            "kind": "finfact-record", "period": {"end": f"{year}-{e}", "fp": fp, "fy": year, "start": f"{year}-{s}"},
            "scale": 0, "source": {"fetched": BOOT, "kind": "sec-companyfacts", "ref": "boot-accn"},
            "unit": unit, "value": value}


SEED = [
    {"asset": "equity", "author": AUTHOR, "cik": "1", "kind": "finfield-entity", "name": "Alpha Corp", "ticker": "AAA US"},
    boot_record("us-gaap:Revenues", 2025, "Q3", q_val(1000, 2025, "Q3")),  # same value: already present
    boot_record("us-gaap:NetIncomeLoss", 2025, "Q3", 1),  # different value: a restatement, skipped
]


@pytest.fixture
def world(tmp_path):
    zp = tmp_path / "companyfacts.zip"
    with zipfile.ZipFile(zp, "w") as z:
        for cik, doc in ((1, AAA), (2, BBB), (3, CCC)):
            z.writestr(f"CIK{cik:010d}.json", json.dumps(doc))
    tickers = tmp_path / "company_tickers.json"
    tickers.write_text(json.dumps({"0": {"cik_str": 1, "ticker": "aaa", "title": "Alpha"},
                                   "1": {"cik_str": 2, "ticker": "bbb", "title": "Beta"}}))
    repo = tmp_path / "repo"
    (repo / "feed").mkdir(parents=True)
    (repo / "feed" / "records-00001.jsonl").write_text(
        "".join(json.dumps(r, sort_keys=True, ensure_ascii=False) + "\n" for r in SEED))
    return zp, tickers, repo


def snapshot(root: Path) -> dict:
    return {p.relative_to(root): p.read_bytes() for p in root.rglob("*") if p.is_file()}


def feed_records(repo: Path) -> list:
    return [json.loads(line) for p in sorted((repo / "feed").glob("records-*.jsonl"))
            for line in p.read_text().splitlines() if line.strip()]


# 1 - identity: fy/fp and fetched are not identity, unit is
def test_identity_ignores_filing_tags_and_fetch_date_keeps_unit():
    a = boot_record("us-gaap:Revenues", 2025, "Q3", 5)
    b = dict(a, period=dict(a["period"], fy=2026, fp="Q1"), source=dict(a["source"], fetched="2026-12-17"))
    assert bp.record_identity(a) == bp.record_identity(b)
    assert bp.record_identity(a) != bp.record_identity(dict(a, unit="EUR"))
    instant = dict(a, period={"end": "2025-09-30", "fy": 2025, "fp": "Q3"})
    assert bp.record_identity(instant)[3] is None


# 2 - the plan: >=4 quarterly periods per concept when the source has them,
# nothing re-minted for a period the feed already holds
def test_history_plan_four_quarters_per_concept(world):
    zp, tickers, repo = world
    res = bp.run(zp, repo, bp.load_ticker_map(tickers), "2026-12-17", log=lambda m: None)
    s = res["stats"]
    assert (s["companies"], s["skipped"], s["errors"]) == (2, 1, 0)
    assert (s["new"], s["present"], s["restated"], s["new_entities"]) == (20, 1, 1, 1)
    assert not res["coverage_before"]  # the bootstrap shape: one quarter per concept
    after = res["coverage_after"]
    assert after["us-gaap:Revenues"] == 1 and after["us-gaap:NetIncomeLoss"] == 1  # AAA yes, BBB (2 quarters) no
    by_c, by_p = res["by_concept"], res["by_period"]
    assert by_c[("us-gaap:Revenues", "quarter")] == 5 + 2  # AAA 2025Q3 already present
    assert by_c[("us-gaap:Revenues", "annual")] == 2  # the two FY durations; YTD frames stay out
    assert by_c[("us-gaap:Assets", "instant")] == 4
    assert by_p[("2025Q3", "quarter")] == 0 and by_p[("2024Q3", "quarter")] == 2


# 3 - --dry-run reports per concept and period, writes and signs nothing
def test_dry_run_writes_nothing(world, tmp_path, monkeypatch, capsys):
    zp, tickers, repo = world
    key = tmp_path / "no-such.key"
    monkeypatch.setenv("FINFIELD_KEY", str(key))
    before = snapshot(repo)
    bp.main([str(zp), str(repo), "--tickers", str(tickers), "--dry-run"])
    out = capsys.readouterr().out
    assert "DRY RUN: 2 companies, would append 20 facts + 1 entity records" in out
    assert "us-gaap:NetIncomeLoss" in out and "2024Q3" in out
    assert snapshot(repo) == before and not key.exists()


@pytest.fixture
def signer(tmp_path, monkeypatch):
    pytest.importorskip("knitweb")
    pytest.importorskip("finknit")
    from knitweb.core import crypto

    import publish

    priv = crypto.generate_keypair()[0]
    key = tmp_path / "publisher.key"
    key.write_text(priv)
    monkeypatch.setattr(publish, "DEFAULT_KEY", key)
    return crypto.address(crypto.public_from_private(priv)), key


def write_manifest(repo, publisher):
    (repo / "feed" / "MANIFEST.json").write_text(json.dumps({"publisher": publisher, "records": len(SEED)}))


# 4 - publishing appends the history once: schema kept, no duplicate identity
# or entity record, bootstrap rows untouched, a second run appends nothing
def test_publish_history_no_duplicates(world, signer, capsys):
    zp, tickers, repo = world
    address, _ = signer
    write_manifest(repo, address)
    argv = [str(zp), str(repo), "--tickers", str(tickers)]
    bp.main(argv)
    recs = feed_records(repo)
    assert recs[: len(SEED)] == SEED
    assert len(recs) == len(SEED) + 20 + 1
    facts = [r for r in recs if r["kind"] == "finfact-record"]
    assert all(set(r) == RECORD_KEYS for r in facts)
    assert len({bp.record_identity(r) for r in facts}) == len(facts)
    assert Counter(r["ticker"] for r in recs if r["kind"] == "finfield-entity") == {"AAA US": 1, "BBB US": 1}
    rev_q = {r["period"]["start"] for r in facts if r["entity"] == "ticker:AAA US"
             and r["concept"] == "us-gaap:Revenues" and bp.period_kind(r["period"]["start"], r["period"]["end"]) == "quarter"}
    assert len(rev_q) >= 4
    head = json.loads((repo / "feed" / "head.json").read_text())
    manifest = json.loads((repo / "feed" / "MANIFEST.json").read_text())
    assert head["length"] == manifest["records"] == len(recs) and manifest["publisher"] == address

    bp.main(argv)  # idempotent: same zip, new run
    assert len(feed_records(repo)) == len(recs)
    assert "appended 0 facts + 0 entity records; 21 already in the feed" in capsys.readouterr().out


# 5 - never sign an existing feed with a foreign key, never mint one
def test_publish_refuses_foreign_or_missing_key(world, signer):
    zp, tickers, repo = world
    _, key = signer
    write_manifest(repo, AUTHOR)  # the real feed's publisher, not the test key
    before = snapshot(repo)
    with pytest.raises(SystemExit, match="signed by " + AUTHOR):
        bp.main([str(zp), str(repo), "--tickers", str(tickers)])
    key.unlink()
    with pytest.raises(SystemExit, match="no publisher key"):
        bp.main([str(zp), str(repo), "--tickers", str(tickers)])
    assert snapshot(repo) == before and not key.exists()


# 6 - the dry run applies the signing gate: a fact that would fail check_fact
# at weave time fails the company in the dry run too
def test_dry_run_counts_signing_gate_errors(world, tmp_path):
    pytest.importorskip("finknit")
    zp, tickers, repo = world
    no_ref = {"entityName": "Alpha Corp", "facts": {"us-gaap": {"Revenues": {"units": {"USD": [
        {k: v for k, v in ob.items() if k != "accn"} for ob in sec_shape([2024], 1000)]}}}}}
    bad = tmp_path / "bad.zip"
    with zipfile.ZipFile(bad, "w") as z:
        z.writestr("CIK0000000001.json", json.dumps(no_ref))
    res = bp.run(bad, repo, bp.load_ticker_map(tickers), "2026-12-17", log=lambda m: None)
    assert (res["stats"]["errors"], res["stats"]["new"]) == (1, 0)
