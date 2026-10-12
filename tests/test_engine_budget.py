from pathlib import Path

from eu5gameparser.savegame import engine


def _save(tmp_path: Path, name: str, size: int) -> Path:
    path = tmp_path / name
    with path.open("wb") as handle:
        handle.truncate(size)
    return path


def test_budget_fits_largest_save_into_budget(monkeypatch, tmp_path) -> None:
    monkeypatch.setattr(engine, "_free_memory_bytes", lambda windows: None)
    monkeypatch.setattr(engine, "MEMORY_BUDGET_GB", 16.0)
    saves = [_save(tmp_path, "a.eu5", 100 * 1024**2), _save(tmp_path, "b.eu5", 600 * 1024**2)]
    # 16 GB / (600 MB x 3.2) = 8.5
    assert engine.budget_jobs(saves, 12, windows=True) == 8
    assert engine.budget_jobs(saves, 4, windows=True) == 4


def test_budget_follows_free_memory_and_never_drops_below_one(monkeypatch, tmp_path) -> None:
    saves = [_save(tmp_path, "a.eu5", 600 * 1024**2)]
    monkeypatch.setattr(engine, "_free_memory_bytes", lambda windows: 8 * 1024**3)
    # (8 - 2 headroom) GB / (600 MB x 3.2) = 3.2
    assert engine.budget_jobs(saves, 12, windows=True) == 3
    monkeypatch.setattr(engine, "_free_memory_bytes", lambda windows: 1 * 1024**3)
    assert engine.budget_jobs(saves, 12, windows=True) == 1


def test_allocation_failure_retries_one_at_a_time(monkeypatch, tmp_path) -> None:
    saves = [_save(tmp_path, f"s{i}.eu5", 10) for i in range(3)]
    calls: list[int] = []

    def fake_call(command, windows, batch, out, game_data, jobs):
        calls.append(jobs)
        ok = jobs == 1
        error = None if ok else "engine exited 9: memory allocation of 151453560 bytes failed"
        return [
            engine.EngineResult(s, ok, out / s.stem if ok else None, None, None, False, error, 0.0, {})
            for s in batch
        ]

    monkeypatch.setattr(engine, "engine_command", lambda batch: (["eu5save"], False))
    monkeypatch.setattr(engine, "budget_jobs", lambda batch, jobs, windows: 3)
    monkeypatch.setattr(engine, "_run_call", fake_call)
    results = engine.run_engine(saves, tmp_path / "out", game_data=tmp_path / "game.json", jobs=12)
    assert calls == [3, 1]
    assert [r.ok for r in results] == [True, True, True]
