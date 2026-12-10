import json
from pathlib import Path

import pytest

from bls_corpus.pipeline import (
    load_series, process_catalog, read_observations, read_series, resolve_memory_limit,
)

FIX = Path(__file__).parent / "fixtures" / "bd"


def test_engine_on_bd_fixtures(tmp_path):
    stats, schema = process_catalog(FIX, tmp_path, "BD")
    assert schema.catalog_path == "bd.series"
    assert stats.series == 40
    assert stats.observations > 0
    assert stats.malformed_rows == 0
    first_id = "BDS0000000000000000110001LQ5"
    row = load_series(tmp_path, first_id)
    assert row["series_id"] == first_id
    assert row["seasonal"] == "S"
    assert row["observations"]
    card = json.loads((tmp_path / "catalog.json").read_text())
    assert card["program"] == "BD"
    assert card["pipeline_version"] == 3
    assert card["series_shards"] and card["observation_shards"]
    assert any(j["catalog_column"] == "industry_code" for j in card["joins"])
    assert (tmp_path / "labels").is_dir()
    assert not (tmp_path / "index.json").exists()
    assert "snapshot_id" not in row


def test_engine_on_other_program_layout(tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir()
    (raw / "ap.series").write_text(
        "series_id\tarea_code\titem_code\tseries_title\tbegin_year\tbegin_period\tend_year\tend_period\n"
        "APU0000701111\t0000\t701111\tFlour, per lb\t1980\tM01\t2026\tM09\n")
    (raw / "ap.data.0.Current").write_text(
        "series_id\tyear\tperiod\tvalue\tfootnote_codes\n"
        "APU0000701111\t1995\tM01\t0.238\t\n"
        "APU0000701111\t1995\tM02\t-\t\n")
    (raw / "ap.area").write_text("area_code\tarea_name\n0000\tU.S. city average\n")
    (raw / "ap.item").write_text("item_code\titem_name\n701111\tFlour, white\n")
    out = tmp_path / "out"
    stats, schema = process_catalog(raw, out, "AP")
    assert stats.series == 1
    assert stats.observations == 2
    assert stats.missing_values == 1
    row = load_series(out, "APU0000701111")
    assert row["series_title"] == "Flour, per lb"
    assert row["area_name"] == "U.S. city average"
    assert row["item_name"] == "Flour, white"
    assert row["observations"][0]["period"] == "M01"
    assert row["observations"][0]["value"] == "0.238"
    assert row["observations"][1]["value"] == "-"
    assert "snapshot_id" not in row
    meta = read_series(out, "APU0000701111")
    assert "area_name" not in meta and meta["observation_count"] == 2
    assert len(read_observations(out, "APU0000701111")) == 2


def test_cu_style_labels_match_sample_shape(tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir()
    (raw / "cu.series").write_text(
        "series_id\tarea_code\titem_code\tseasonal\tperiodicity_code\tbase_code\t"
        "base_period\tseries_title\tfootnote_codes\tbegin_year\tbegin_period\tend_year\tend_period\n"
        "CUSR0000SA0\t0000\tSA0\tS\tR\tS\t1982-84=100\t"
        "All items in U.S. city average, all urban consumers, seasonally adjusted\t\t"
        "1947\tM01\t2026\tM09\n")
    (raw / "cu.data.0.Current").write_text(
        "series_id\tyear\tperiod\tvalue\tfootnote_codes\n"
        "CUSR0000SA0\t1997\tM01\t159.40\t\n")
    (raw / "cu.area").write_text("area_code\tarea_name\n0000\tU.S. city average\n")
    (raw / "cu.item").write_text("item_code\titem_name\nSA0\tAll items\n")
    (raw / "cu.base").write_text("base_code\tbase_name\nS\tCurrent\n")
    out = tmp_path / "out"
    process_catalog(raw, out, "CU")
    row = load_series(out, "CUSR0000SA0")
    assert row["area_name"] == "U.S. city average"
    assert row["item_name"] == "All items"
    assert row["base_period"] == "1982-84=100"
    assert row["series_title"].startswith("All items in U.S. city average")


def test_ws_series_file(tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir()
    (raw / "ws.series").write_text(
        "series_id\tmeasure_code\tseasonal\tseries_title\tbegin_year\tbegin_period\tend_year\tend_period\n"
        "WSU001\t001\tU\tDays of idleness\t1947\tM13\t2026\tM09\n")
    (raw / "ws.data.1.AllData").write_text(
        "series_id\tyear\tperiod\tvalue\tfootnote_codes\n"
        "WSU001\t1947\tM13\t25720\t\n")
    (raw / "ws.measure").write_text("measure_code\tmeasure_text\n001\tDays of idleness\n")
    (raw / "ws.seasonal").write_text("seasonal_code\tseasonal_text\nU\tNot Seasonally Adjusted\n")
    out = tmp_path / "out"
    process_catalog(raw, out, "WS")
    row = load_series(out, "WSU001")
    assert row["measure_text"] == "Days of idleness"
    assert row["observations"][0]["value"] == "25720"


def test_pc_product_names_use_industry_and_product(tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir()
    (raw / "pc.series").write_text(
        "series_id\tindustry_code\tproduct_code\n"
        "PCU001A\t001\t01\n"
        "PCU002A\t002\t01\n"
        "PCU003A\t003\t01\n")
    (raw / "pc.product").write_text(
        "industry_code\tproduct_code\tproduct_name\n"
        "001\t01\tFirst industry product\n"
        "002\t01\tSecond industry product\n")
    (raw / "pc.data.0.Current").write_text(
        "series_id\tyear\tperiod\tvalue\tfootnote_codes\n"
        "PCU001A\t2026\tM01\t100\t\n"
        "PCU002A\t2026\tM01\t200\t\n"
        "PCU003A\t2026\tM01\t300\t\n")
    out = tmp_path / "out"
    process_catalog(raw, out, "PC")
    rows = [load_series(out, f"PCU00{i}A") for i in (1, 2, 3)]
    assert [r["product_name"] for r in rows] == [
        "First industry product", "Second industry product", None]
    assert all(r["product_code"] == "01" for r in rows)
    assert [r["observations"][0]["value"] for r in rows] == ["100", "200", "300"]
    card = json.loads((out / "catalog.json").read_text())
    join = next(j for j in card["joins"] if j["file"] == "pc.product")
    assert join["context_column"] == "industry_code"
    assert join["matched"] == 2
    assert join["unmatched"] == 1
    labels = json.loads((out / "labels" / "product.json").read_text())
    assert labels["lookup_columns"] == ["industry_code", "product_code"]
    assert len(labels["rows"]) == 2


def test_identical_data_files_are_loaded_once(tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir()
    (raw / "bd.series").write_text(
        "series_id\tseasonal\tbegin_year\tbegin_period\tend_year\tend_period\n"
        "BDS1\tU\t2020\tQ01\t2020\tQ01\n")
    body = ("series_id\tyear\tperiod\tvalue\tfootnote_codes\n"
            "BDS1\t2020\tQ01\t10\t\n")
    (raw / "bd.data.0.Current").write_text(body)
    (raw / "bd.data.1.AllData").write_text(body)
    out = tmp_path / "out"
    stats, _ = process_catalog(raw, out, "BD", extra={
        "files": [
            {"name": "bd.data.0.Current", "sha256": "same", "size": len(body),
             "role": "observations", "download_status": "downloaded"},
            {"name": "bd.data.1.AllData", "sha256": "same", "size": len(body),
             "role": "observations", "download_status": "downloaded"},
        ]})
    assert stats.series == 1 and stats.observations == 1
    # AllData outranks Current, so the duplicate Current file is the one skipped.
    assert stats.identical_data_files == ["bd.data.0.Current"]
    assert stats.duplicate_identical >= 1
    assert load_series(out, "BDS1")["observations"][0]["value"] == "10"


@pytest.mark.parametrize(
    ("current_value", "current_footnote", "conflicts"),
    [("10", "A", 0), ("11", "A", 1), ("10", "B", 1)],
)
def test_overlapping_observations_compare_value_and_footnote(
    tmp_path, current_value, current_footnote, conflicts
):
    raw = tmp_path / "raw"
    raw.mkdir()
    (raw / "bd.series").write_text("series_id\nBDS1\n")
    header = "series_id\tyear\tperiod\tvalue\tfootnote_codes\n"
    (raw / "bd.data.1.AllData").write_text(
        header + "BDS1\t2020\tQ01\t10\tA\nBDS1\t2020\tQ02\t20\t\n"
    )
    (raw / "bd.data.0.Current").write_text(
        header + f"BDS1\t2020\tQ01\t{current_value}\t{current_footnote}\n"
    )
    out = tmp_path / "out"
    if conflicts:
        with pytest.raises(RuntimeError, match="1 conflicting observation keys"):
            process_catalog(raw, out, "BD")
        validation = json.loads((out / "validation.json").read_text())
        assert validation["duplicate_conflicts"] == conflicts
        return

    stats, _ = process_catalog(raw, out, "BD")
    assert stats.duplicate_identical == 1
    assert stats.observations == 2


def test_shards_roll_without_splitting_a_series(tmp_path, monkeypatch):
    import bls_corpus.pipeline as pl
    monkeypatch.setattr(pl, "SHARD_MAX_BYTES", 400)
    monkeypatch.setattr(pl, "SHARD_MAX_ROWS", 2)
    raw = tmp_path / "raw"
    raw.mkdir()
    series = ["S%03d" % i for i in range(5)]
    (raw / "xx.series").write_text(
        "series_id\tbegin_year\tbegin_period\tend_year\tend_period\n"
        + "".join(f"{sid}\t2020\tM01\t2020\tM02\n" for sid in series))
    (raw / "xx.data.0.Current").write_text(
        "series_id\tyear\tperiod\tvalue\tfootnote_codes\n"
        + "".join(f"{sid}\t2020\tM01\t{i}\t\n{sid}\t2020\tM02\t{i+1}\t\n"
                  for i, sid in enumerate(series)))
    out = tmp_path / "out"
    stats, _ = process_catalog(raw, out, "XX")
    card = json.loads((out / "catalog.json").read_text())
    assert stats.series == 5 and len(card["series_shards"]) >= 2
    assert len(card["observation_shards"]) >= 2
    # No series_id appears in two observation shards.
    seen = {}
    for shard in card["observation_shards"]:
        with (out / shard["path"]).open() as handle:
            for line in handle:
                sid = json.loads(line)["series_id"]
                assert sid not in seen or seen[sid] == shard["path"]
                seen[sid] = shard["path"]
    assert load_series(out, "S003")["observations"][0]["value"] == "3"


def test_multi_year_history_is_not_collapsed_to_one_point(tmp_path):
    """Regression for 'downloaded but only one data point': keep every year/period."""
    raw = tmp_path / "raw"
    raw.mkdir()
    (raw / "xx.series").write_text(
        "series_id\tbegin_year\tbegin_period\tend_year\tend_period\n"
        "XX1\t2011\tA01\t2020\tA01\n")
    header = "series_id\tyear\tperiod\tvalue\tfootnote_codes\n"
    history = "".join(f"XX1\t{y}\tA01\t{y - 2000}\t\n" for y in range(2011, 2021))
    (raw / "xx.data.1.AllData").write_text(header + history)
    # Current is a one-year subset; must not replace AllData history.
    (raw / "xx.data.0.Current").write_text(header + "XX1\t2020\tA01\t20\t\n")
    out = tmp_path / "out"
    stats, _ = process_catalog(raw, out, "XX")
    row = load_series(out, "XX1")
    years = [o["year"] for o in row["observations"]]
    assert stats.observations == 10
    assert years == [str(y) for y in range(2011, 2021)]
    assert row.get("observation_count") == 10


def test_ca_like_biennial_series_can_legitimately_have_one_value(tmp_path):
    """CA/CS-style catalogs often publish begin_year==end_year; one obs is correct."""
    raw = tmp_path / "raw"
    raw.mkdir()
    (raw / "ca.series").write_text(
        "series_id\tbegin_year\tbegin_period\tend_year\tend_period\n"
        "CAU00X00000013000\t2024\tA01\t2024\tA01\n")
    (raw / "ca.data.1.AllData").write_text(
        "series_id\tyear\tperiod\tvalue\tfootnote_codes\n"
        "CAU00X00000013000\t2024\tA01\t54.9\t\n")
    out = tmp_path / "out"
    stats, _ = process_catalog(raw, out, "CA")
    row = load_series(out, "CAU00X00000013000")
    assert stats.observations == 1
    assert len(row["observations"]) == 1
    assert row["observations"][0]["value"] == "54.9"


def test_low_memory_limit_on_many_short_series(tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir()
    n = 5000
    with (raw / "zz.series").open("w") as series, (raw / "zz.data.0.Current").open("w") as data:
        series.write("series_id\tbegin_year\tbegin_period\tend_year\tend_period\n")
        data.write("series_id\tyear\tperiod\tvalue\tfootnote_codes\n")
        for i in range(n):
            sid = f"Z{i:05d}"
            series.write(f"{sid}\t2020\tA01\t2020\tA01\n")
            data.write(f"{sid}\t2020\tA01\t{i}\t\n")
    out = tmp_path / "out"
    stats, _ = process_catalog(raw, out, "ZZ", memory_limit="64MB")
    assert stats.series == n and stats.observations == n
    assert load_series(out, "Z00042")["observations"][0]["value"] == "42"


def test_resolve_memory_limit_auto_and_explicit(monkeypatch):
    monkeypatch.setenv("SLURM_MEM_PER_NODE", "8192")  # MB
    monkeypatch.setattr("bls_corpus.pipeline.os.sysconf",
                        lambda name: 4096 if name == "SC_PAGE_SIZE" else 10**9)
    # Force cgroup reads to miss so Slurm wins.
    monkeypatch.setattr("bls_corpus.pipeline.Path.read_text",
                        lambda self: (_ for _ in ()).throw(OSError()))
    assert resolve_memory_limit("16GB") == "16GB"
    # 60% of 8192 MB ≈ 4.8GB -> 4GB after integer division of bytes to GB.
    assert resolve_memory_limit("auto") == "4GB"
