"""Tests for FULL_TABLE replication ignoring state bookmarks.

This test file demonstrates the issue where FULL_TABLE replication
still reads and applies state bookmarks, causing it to behave like
an incremental sync instead of a full table sync.

Expected behavior:
- When replication_method is FULL_TABLE, state bookmarks should be ignored
- All records should be emitted unconditionally, not filtered by prior state
"""

from __future__ import annotations

import pytest

from singer_sdk._singerlib import Catalog, MetadataMapping
from singer_sdk.helpers import _state
from singer_sdk.streams.core import REPLICATION_FULL_TABLE, REPLICATION_INCREMENTAL
from tests.core.conftest import FullTableStream, SimpleTestStream, SimpleTestTap


def test_full_table_ignores_state_bookmarks(tap: SimpleTestTap):
    """Test that FULL_TABLE replication ignores state bookmarks.
    
    This test demonstrates the bug where a stream with FULL_TABLE replication
    still uses state bookmarks to filter records, when it should ignore them
    and emit all records.
    
    Expected behavior:
    - State bookmarks should be ignored when replication_method is FULL_TABLE
    - get_starting_replication_key_value() should return None
    - _write_starting_replication_value() should not write state to starting_replication_value
    
    Current (buggy) behavior:
    - State bookmarks are read and applied even when replication_method is FULL_TABLE
    - This causes the stream to filter records as if it were incremental
    """
    # Create a stream that defaults to FULL_TABLE (no replication key)
    stream = FullTableStream(tap)
    
    # Verify the stream has FULL_TABLE replication
    assert stream.replication_method == REPLICATION_FULL_TABLE
    assert stream.replication_key is None
    
    # Load state with existing bookmarks (simulating a previous sync)
    # This state should be IGNORED for FULL_TABLE replication
    tap.load_state(
        {
            "bookmarks": {
                stream.name: {
                    "replication_key": "some_key",
                    "replication_key_value": "2021-02-01T00:00:00Z",
                },
            },
        },
    )
    
    # Get the stream state
    state = stream.get_context_state(None)
    
    # Write starting replication value (this is called during _sync_records)
    stream._write_starting_replication_value(None)
    
    # For FULL_TABLE replication, starting_replication_value should NOT be set from state
    # It should be None because state bookmarks should be ignored
    starting_value = _state.get_starting_replication_value(state)
    
    # THIS ASSERTION SHOULD PASS but will FAIL with the current buggy code
    # because _write_starting_replication_value incorrectly writes state bookmarks
    # even when replication_method is FULL_TABLE
    assert starting_value is None, (
        f"FULL_TABLE replication should ignore state bookmarks, "
        f"but starting_replication_value was set to: {starting_value}"
    )


def test_forced_full_table_ignores_state_with_replication_key(tap: SimpleTestTap):
    """Test that forced FULL_TABLE replication ignores state even when replication key exists.
    
    This test covers the case where a stream normally has incremental replication
    (has a replication_key), but is forced to FULL_TABLE via catalog.
    
    The key bug scenario: catalog specifies FULL_TABLE replication but keeps the 
    replication_key (instead of setting it to None). In this case, the stream will have:
    - replication_key set (not None)
    - forced_replication_method = FULL_TABLE
    
    Expected behavior:
    - Even though the stream has a replication_key, when forced to FULL_TABLE,
      it should ignore state bookmarks
    - get_starting_replication_key_value() should return None
    """
    # Create a stream that normally has incremental replication
    stream = SimpleTestStream(tap)
    
    # Verify it starts as incremental
    assert stream.replication_method == REPLICATION_INCREMENTAL
    assert stream.replication_key == "updatedAt"
    
    # Load state with existing bookmarks
    tap.load_state(
        {
            "bookmarks": {
                stream.name: {
                    "replication_key": "updatedAt",
                    "replication_key_value": "2021-02-01T00:00:00Z",
                },
            },
        },
    )
    
    # Before forcing to FULL_TABLE, the stream should use state
    stream._write_starting_replication_value(None)
    state_before = stream.get_context_state(None)
    starting_value_before = _state.get_starting_replication_value(state_before)
    
    # Should have a starting value from state (incremental behavior)
    assert starting_value_before is not None
    
    # Now force the stream to FULL_TABLE via catalog
    # IMPORTANT: This catalog keeps the replication_key but sets replication_method to FULL_TABLE
    # This is the bug scenario - the replication_key is still set even though method is FULL_TABLE
    stream.apply_catalog(
        catalog=Catalog.from_dict(
            {
                "streams": [
                    {
                        "tap_stream_id": stream.name,
                        "metadata": MetadataMapping(),
                        "key_properties": ["id"],
                        "stream": stream.name,
                        "schema": stream.schema,
                        "replication_method": REPLICATION_FULL_TABLE,
                        "replication_key": "updatedAt",  # Keep replication key!
                    },
                ],
            },
        ),
    )
    
    # Verify the stream is now FULL_TABLE but still has a replication_key
    assert stream.replication_method == REPLICATION_FULL_TABLE
    assert stream.forced_replication_method == REPLICATION_FULL_TABLE
    assert stream.replication_key == "updatedAt", "Replication key should still be set"
    
    # Re-write starting replication value after forcing to FULL_TABLE
    stream._write_starting_replication_value(None)
    state_after = stream.get_context_state(None)
    starting_value_after = _state.get_starting_replication_value(state_after)
    
    # THIS ASSERTION SHOULD PASS but will FAIL with the current buggy code
    # When replication_method is FULL_TABLE, starting_replication_value should be None
    # But the bug is that _write_starting_replication_value only checks if replication_key exists,
    # not whether replication_method is FULL_TABLE
    assert starting_value_after is None, (
        f"FULL_TABLE replication should ignore state bookmarks, "
        f"but starting_replication_value was set to: {starting_value_after}"
    )


def test_full_table_emits_all_records_regardless_of_state(tap: SimpleTestTap):
    """Test that FULL_TABLE replication emits all records, not filtered by state.
    
    This test verifies the end-to-end behavior: when a stream uses FULL_TABLE
    replication and has existing state, it should still emit ALL records,
    not just records after the bookmark.
    """
    # Create a stream with FULL_TABLE replication
    stream = FullTableStream(tap)
    
    # Verify FULL_TABLE replication
    assert stream.replication_method == REPLICATION_FULL_TABLE
    
    # Load state with bookmarks (which should be ignored)
    tap.load_state(
        {
            "bookmarks": {
                stream.name: {
                    "replication_key": "id",
                    "replication_key_value": "2",  # Only records > 2 would sync if incremental
                },
            },
        },
    )
    
    # Sync records
    records = list(stream._sync_records(context=None, write_messages=False))
    
    # For FULL_TABLE, ALL records should be emitted (3 records in FullTableStream)
    # If state was incorrectly applied, we might get fewer records
    assert len(records) == 3, (
        f"FULL_TABLE should emit all 3 records regardless of state, "
        f"but got {len(records)} records"
    )
    
    # Verify we got all the expected records
    record_ids = [r["id"] for r in records]
    assert record_ids == [1, 2, 3], (
        f"Expected all records [1, 2, 3], but got {record_ids}"
    )


def test_full_table_get_starting_replication_key_value_returns_none(tap: SimpleTestTap):
    """Test that get_starting_replication_key_value() returns None for FULL_TABLE.
    
    This test verifies that the public API method for getting starting replication
    values returns None when replication_method is FULL_TABLE, even if state exists.
    """
    # Create a stream with incremental replication
    stream = SimpleTestStream(tap)
    
    # Load state with bookmarks
    tap.load_state(
        {
            "bookmarks": {
                stream.name: {
                    "replication_key": "updatedAt",
                    "replication_key_value": "2021-02-01T00:00:00Z",
                },
            },
        },
    )
    
    # Force to FULL_TABLE via catalog
    stream.apply_catalog(
        catalog=Catalog.from_dict(
            {
                "streams": [
                    {
                        "tap_stream_id": stream.name,
                        "metadata": MetadataMapping(),
                        "key_properties": ["id"],
                        "stream": stream.name,
                        "schema": stream.schema,
                        "replication_method": REPLICATION_FULL_TABLE,
                        "replication_key": "updatedAt",
                    },
                ],
            },
        ),
    )
    
    assert stream.replication_method == REPLICATION_FULL_TABLE
    
    # Write starting replication value
    stream._write_starting_replication_value(None)
    
    # Get starting replication key value - should be None for FULL_TABLE
    starting_value = stream.get_starting_replication_key_value(None)
    
    # THIS SHOULD PASS but will FAIL - starting value should be None for FULL_TABLE
    assert starting_value is None, (
        f"FULL_TABLE replication should return None from get_starting_replication_key_value(), "
        f"but got: {starting_value}"
    )


def test_full_table_get_starting_timestamp_returns_none(tap: SimpleTestTap):
    """Test that get_starting_timestamp() returns None for FULL_TABLE.
    
    This test verifies that timestamp-based starting values are also None
    for FULL_TABLE replication, even if state with timestamp exists.
    """
    # Create a stream with incremental replication and timestamp replication key
    stream = SimpleTestStream(tap)
    
    assert stream.is_timestamp_replication_key
    
    # Load state with timestamp bookmarks
    tap.load_state(
        {
            "bookmarks": {
                stream.name: {
                    "replication_key": "updatedAt",
                    "replication_key_value": "2021-02-01T00:00:00Z",
                },
            },
        },
    )
    
    # Force to FULL_TABLE
    stream.apply_catalog(
        catalog=Catalog.from_dict(
            {
                "streams": [
                    {
                        "tap_stream_id": stream.name,
                        "metadata": MetadataMapping(),
                        "key_properties": ["id"],
                        "stream": stream.name,
                        "schema": stream.schema,
                        "replication_method": REPLICATION_FULL_TABLE,
                        "replication_key": "updatedAt",
                    },
                ],
            },
        ),
    )
    
    assert stream.replication_method == REPLICATION_FULL_TABLE
    
    # Write starting replication value
    stream._write_starting_replication_value(None)
    
    # Get starting timestamp - should be None for FULL_TABLE
    starting_timestamp = stream.get_starting_timestamp(None)
    
    # THIS SHOULD PASS but will FAIL
    assert starting_timestamp is None, (
        f"FULL_TABLE replication should return None from get_starting_timestamp(), "
        f"but got: {starting_timestamp}"
    )


def test_full_table_with_start_date_still_ignores_state(tap: SimpleTestTap):
    """Test that FULL_TABLE ignores state even when start_date is configured.
    
    This tests the interaction between start_date config and FULL_TABLE replication.
    Even when start_date is set, FULL_TABLE should not use state bookmarks.
    """
    # Create a stream with incremental replication
    stream = SimpleTestStream(tap)
    
    # The tap already has start_date = "2021-01-01" configured
    assert tap.config.get("start_date") == "2021-01-01"
    
    # Load state with a MORE RECENT bookmark than start_date
    tap.load_state(
        {
            "bookmarks": {
                stream.name: {
                    "replication_key": "updatedAt",
                    "replication_key_value": "2021-03-01T00:00:00Z",  # After start_date
                },
            },
        },
    )
    
    # Force to FULL_TABLE
    stream.apply_catalog(
        catalog=Catalog.from_dict(
            {
                "streams": [
                    {
                        "tap_stream_id": stream.name,
                        "metadata": MetadataMapping(),
                        "key_properties": ["id"],
                        "stream": stream.name,
                        "schema": stream.schema,
                        "replication_method": REPLICATION_FULL_TABLE,
                        "replication_key": "updatedAt",
                    },
                ],
            },
        ),
    )
    
    assert stream.replication_method == REPLICATION_FULL_TABLE
    
    # Write starting replication value
    stream._write_starting_replication_value(None)
    state = stream.get_context_state(None)
    starting_value = _state.get_starting_replication_value(state)
    
    # For FULL_TABLE, starting value should be None, NOT start_date, NOT the bookmark
    # THIS SHOULD PASS but will FAIL - it will use the bookmark
    assert starting_value is None, (
        f"FULL_TABLE should ignore both state and start_date, "
        f"but starting_replication_value was set to: {starting_value}"
    )


def test_scenario_incremental_then_forced_full_table(tap: SimpleTestTap):
    """Test the real-world scenario: incremental sync, then forced to FULL_TABLE.
    
    This reproduces the bug scenario described in the issue:
    1. Run a stream incrementally so a bookmark is written to state
    2. Force the replication method to FULL_TABLE
    3. Run the tap again
    
    Expected: All records should be emitted
    Bug: Records are still filtered using the previous bookmark
    """
    # Create a stream with incremental replication
    stream = SimpleTestStream(tap)
    
    # STEP 1: First sync as incremental (simulated by loading state)
    assert stream.replication_method == REPLICATION_INCREMENTAL
    
    # Simulate that we previously synced up to 2021-02-01
    # This means we got records with updatedAt <= 2021-02-01
    tap.load_state(
        {
            "bookmarks": {
                stream.name: {
                    "replication_key": "updatedAt",
                    "replication_key_value": "2021-02-01T00:00:00Z",
                },
            },
        },
    )
    
    # STEP 2: Now force to FULL_TABLE (e.g., user wants to resync everything)
    stream.apply_catalog(
        catalog=Catalog.from_dict(
            {
                "streams": [
                    {
                        "tap_stream_id": stream.name,
                        "metadata": MetadataMapping(),
                        "key_properties": ["id"],
                        "stream": stream.name,
                        "schema": stream.schema,
                        "replication_method": REPLICATION_FULL_TABLE,
                        "replication_key": "updatedAt",  # Still has replication key
                    },
                ],
            },
        ),
    )
    
    assert stream.replication_method == REPLICATION_FULL_TABLE
    
    # STEP 3: Sync again - should get ALL records, not filtered by bookmark
    stream._write_starting_replication_value(None)
    
    # Check if state bookmark is being used (it shouldn't be)
    state = stream.get_context_state(None)
    starting_value = _state.get_starting_replication_value(state)
    
    # BUG: This will fail because starting_value will be "2021-02-01T00:00:00Z"
    # Expected: None (no filtering)
    assert starting_value is None, (
        f"After forcing to FULL_TABLE, bookmark should be ignored. "
        f"But starting_replication_value was set to: {starting_value}. "
        f"This means records would be filtered, not doing a true full-table sync."
    )
    
    # Verify ALL records would be synced (not filtered)
    records = list(stream._sync_records(context=None, write_messages=False))
    
    # SimpleTestStream has 3 records with dates: 2021-01-01, 2021-02-01, 2021-03-01
    # If bookmark filtering is applied, we might miss records
    assert len(records) == 3, (
        f"FULL_TABLE should emit all 3 records, but got {len(records)}. "
        f"Records are being incorrectly filtered by the previous bookmark."
    )


def test_forced_full_table_clears_state_bookmark(tap: SimpleTestTap):
    """Test that forcing FULL_TABLE should effectively clear/ignore the bookmark.
    
    When a stream is forced to FULL_TABLE, any existing bookmark in state
    should be treated as if it doesn't exist.
    """
    # Create stream and load state
    stream = SimpleTestStream(tap)
    
    tap.load_state(
        {
            "bookmarks": {
                stream.name: {
                    "replication_key": "updatedAt",
                    "replication_key_value": "2021-02-01T00:00:00Z",
                },
            },
        },
    )
    
    # Verify state exists
    initial_state = stream.get_context_state(None)
    assert initial_state.get("replication_key_value") == "2021-02-01T00:00:00Z"
    
    # Force to FULL_TABLE
    stream.apply_catalog(
        catalog=Catalog.from_dict(
            {
                "streams": [
                    {
                        "tap_stream_id": stream.name,
                        "metadata": MetadataMapping(),
                        "key_properties": ["id"],
                        "stream": stream.name,
                        "schema": stream.schema,
                        "replication_method": REPLICATION_FULL_TABLE,
                        "replication_key": "updatedAt",
                    },
                ],
            },
        ),
    )
    
    # Write starting replication value
    stream._write_starting_replication_value(None)
    
    # Even though state has a bookmark, starting_replication_value should be None
    state = stream.get_context_state(None)
    starting_value = _state.get_starting_replication_value(state)
    
    # THIS SHOULD PASS but will FAIL
    assert starting_value is None, (
        f"FULL_TABLE should effectively clear the bookmark, "
        f"but starting_replication_value was: {starting_value}"
    )


def test_incremental_still_uses_state(tap: SimpleTestTap):
    """Test that INCREMENTAL replication still correctly uses state bookmarks.
    
    This test ensures our fix doesn't break incremental replication,
    which should continue to use state bookmarks.
    """
    # Create a stream with incremental replication
    stream = SimpleTestStream(tap)
    
    # Verify incremental replication
    assert stream.replication_method == REPLICATION_INCREMENTAL
    assert stream.replication_key == "updatedAt"
    
    # Load state with bookmarks
    tap.load_state(
        {
            "bookmarks": {
                stream.name: {
                    "replication_key": "updatedAt",
                    "replication_key_value": "2021-02-01T00:00:00Z",
                },
            },
        },
    )
    
    # Write starting replication value
    stream._write_starting_replication_value(None)
    state = stream.get_context_state(None)
    starting_value = _state.get_starting_replication_value(state)
    
    # For INCREMENTAL replication, starting_replication_value SHOULD be set from state
    assert starting_value is not None, (
        "INCREMENTAL replication should use state bookmarks"
    )
    assert starting_value == "2021-02-01T00:00:00Z", (
        f"Expected bookmark value '2021-02-01T00:00:00Z', got '{starting_value}'"
    )
