from scripts.export_to_parquet import duckdb_memory_limit


def _meminfo(tmp_path, available_kb):
    path = tmp_path / "meminfo"
    path.write_text(f"MemTotal:       32000000 kB\nMemAvailable:   {available_kb} kB\n")
    return str(path)


def test_caps_at_half_of_available_memory(tmp_path, monkeypatch):
    monkeypatch.delenv("EXPORT_DUCKDB_MEMORY_LIMIT", raising=False)
    assert duckdb_memory_limit(_meminfo(tmp_path, 12_000_000)) == "5859MB"


def test_floor_of_2gb(tmp_path, monkeypatch):
    monkeypatch.delenv("EXPORT_DUCKDB_MEMORY_LIMIT", raising=False)
    assert duckdb_memory_limit(_meminfo(tmp_path, 1_000_000)) == "2048MB"


def test_env_override_and_missing_meminfo(tmp_path, monkeypatch):
    monkeypatch.setenv("EXPORT_DUCKDB_MEMORY_LIMIT", "8GB")
    assert duckdb_memory_limit(_meminfo(tmp_path, 12_000_000)) == "8GB"
    monkeypatch.delenv("EXPORT_DUCKDB_MEMORY_LIMIT")
    assert duckdb_memory_limit(str(tmp_path / "nope")) is None
