"""Keep saved annotation drafts attached across rating metadata writes."""

from __future__ import annotations

import hashlib
from collections.abc import Iterable
from pathlib import Path

from pipeline.shared.core import DomainError, digest, now

from .merges import (
    is_rating_metadata_path,
    source_entries,
    stable_source_entries,
)


def _optional(store, kind: str, key: str):
    try:
        return store.get(kind, key)
    except DomainError as exc:
        if exc.code == 404:
            return None
        raise


def _copy_instruction_cache(
    store, path: Path, old_signature: str, signature: str
) -> None:
    from .instruction_review import instruction_source_key

    old_key = instruction_source_key(path, old_signature)
    new_key = instruction_source_key(path, signature)
    if (
        old_key == new_key
        or _optional(store, "instruction_source", new_key) is not None
    ):
        return
    cached = _optional(store, "instruction_source", old_key)
    if cached is not None:
        store.put("instruction_source", new_key, {"data": cached["data"]})


def _fingerprints(path: Path, entries) -> tuple[str, str]:
    """Return the full storage signature and the content-stable signature."""
    signature = digest(entries)
    stable = digest(stable_source_entries(path, entries))
    return signature, stable


def _draft(store, kind: str, path: Path):
    key = hashlib.sha256(str(path).encode()).hexdigest()
    row = _optional(store, kind, key)
    if row is not None and row.get("dataset_path") != str(path):
        return None
    return row


def prepare_rating_rebase(store, path: Path) -> dict | None:
    """Record which current drafts may follow this exact rating write."""
    path = Path(path)
    instruction = _draft(store, "instruction_draft", path)
    subtask = _draft(store, "subtask_draft", path)
    if instruction is None and subtask is None:
        return None

    signature, stable_signature = _fingerprints(path, source_entries(path)[0])
    allowed_instruction = (
        instruction is not None and instruction.get("source_signature") == signature
    )
    allowed_subtask = (
        subtask is not None and subtask.get("source_signature") == signature
    )
    if not allowed_instruction and not allowed_subtask:
        return None
    return {
        "dataset_path": str(path),
        "source_signature": signature,
        "stable_source_signature": stable_signature,
        "instruction": allowed_instruction,
        "subtask": allowed_subtask,
        "changed_files": [],
    }


def apply_rating_rebase(
    store,
    path: Path,
    plan: dict | None,
    *,
    operation_id: str | None = None,
    changed_files: Iterable[str] = (),
) -> bool:
    """Carry eligible drafts across an applied or replayed rating publication."""
    if not isinstance(plan, dict):
        return False
    expected_signature = plan.get("source_signature")
    stable_signature = plan.get("stable_source_signature")
    if (
        not isinstance(expected_signature, str)
        or len(expected_signature) != 64
        or not isinstance(stable_signature, str)
        or len(stable_signature) != 64
    ):
        return False

    path = Path(path)
    if plan.get("dataset_path") not in (None, str(path)):
        return False
    files = sorted(set(plan.get("changed_files") or ()) | set(changed_files))
    if not files or any(not is_rating_metadata_path(name) for name in files):
        return False

    entries = source_entries(path)[0]
    signature, current_stable = _fingerprints(path, entries)
    if signature == expected_signature:
        return False
    if current_stable != stable_signature:
        return False

    pending_instruction = bool(plan.get("instruction"))
    pending_subtask = bool(plan.get("subtask"))
    if not pending_instruction and not pending_subtask:
        return False

    timestamp = now()

    def rebase(row):
        if row["source_signature"] != expected_signature:
            return False
        row.update(
            source_signature=signature,
            revision=row["revision"] + 1,
            updated_at=timestamp,
            last_rating_rebase={
                "old_source_signature": expected_signature,
                "source_signature": signature,
                "operation_id": operation_id,
                "changed_files": files,
                "at": timestamp,
            },
        )
        return True

    rebased = False
    if pending_instruction:
        from .instruction_review import publish_instruction_draft

        instruction = _draft(store, "instruction_draft", path)
        if instruction is not None and rebase(instruction):
            _copy_instruction_cache(store, path, expected_signature, signature)
            publish_instruction_draft(store, instruction)
            rebased = True

    if pending_subtask:
        from .subtask_review import publish_subtask_draft

        subtask = _draft(store, "subtask_draft", path)
        if subtask is not None and rebase(subtask):
            publish_subtask_draft(store, subtask)
            rebased = True
    return rebased
