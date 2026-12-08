"""Tests for ``mko_data_cleaner.core.utils`` helpers."""

import io
import sys

import pytest

from mko_data_cleaner.core.utils import progress_bar


def _render_progress(
    monkeypatch: pytest.MonkeyPatch,
    encoding: str,
    message: str,
    current: int,
    total: int,
) -> str:
    """Run ``progress_bar`` against a stream with ``encoding`` and capture output.

    ``newline=""`` disables platform newline translation so the trailing
    newline from a completed call is deterministic. Real stdout is restored
    (via ``monkeypatch.undo()``) before detaching/decoding the capture
    buffer, so printing the detached stream is never attempted.
    """
    buffer = io.BytesIO()
    stream = io.TextIOWrapper(buffer, encoding=encoding, newline="")
    monkeypatch.setattr(sys, "stdout", stream)
    try:
        progress_bar(message, current, total)
        stream.flush()
    finally:
        monkeypatch.undo()
    detached = stream.detach()
    detached.flush()
    return detached.getvalue().decode(encoding)


def test_progress_bar_cp1251_falls_back_to_ascii_bar(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    text = _render_progress(monkeypatch, "cp1251", "Reading data", 1, 2)

    assert "#" * 10 + "-" * 10 in text
    assert "50%" in text
    assert "Reading data" in text
    assert "█" not in text
    assert "░" not in text
    assert "—" not in text
    # Incomplete call: no trailing newline.
    assert not text.endswith("\n")


def test_progress_bar_cp1251_completed_call_ends_with_newline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    text = _render_progress(monkeypatch, "cp1251", "Reading data", 2, 2)

    assert "#" * 20 in text
    assert "100%" in text
    assert "█" not in text
    assert "░" not in text
    # Completed call (current == total): bare print() adds the newline.
    assert text.endswith("\n")


def test_progress_bar_cp1251_cyrillic_message_preserved(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Cyrillic encodes in cp1251, so the first fallback (ASCII bar) must
    # keep the original message unchanged rather than escaping it.
    text = _render_progress(monkeypatch, "cp1251", "Чтение данных", 1, 2)

    assert "#" * 10 + "-" * 10 in text
    assert "Чтение данных" in text
    assert "█" not in text
    assert "░" not in text
    assert "\\u" not in text


def test_progress_bar_utf8_uses_unicode_bar(monkeypatch: pytest.MonkeyPatch) -> None:
    text = _render_progress(monkeypatch, "utf-8", "Reading data", 1, 2)

    assert "█" * 10 + "░" * 10 in text
    assert "—" in text
    assert "50%" in text
    assert "Reading data" in text
    assert not text.endswith("\n")


def test_progress_bar_cp1251_unencodable_message_is_sanitized(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    text = _render_progress(monkeypatch, "cp1251", "Reading ✅ data", 1, 2)

    assert "#" * 10 + "-" * 10 in text
    assert "50%" in text
    assert "█" not in text
    assert "░" not in text
    assert "Reading" in text
    assert "data" in text
    # backslashreplace escaping of the unencodable emoji.
    assert "\\u2705" in text
