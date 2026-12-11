from pipeline.client.capture_sources.arx_buttons import ArxButtonSequence


def test_fresh_gravity_press_starts_without_repeating_home():
    buttons = ArxButtonSequence()
    buttons.observe([0, 0], 0)
    buttons.observe([0, 1], 1)
    buttons.observe([0, 0], 2)
    buttons.observe([1, 0], 3)
    buttons.arm(4)
    buttons.observe([1, 0], 5)  # Held before the click.
    buttons.observe([0, 0], 6)
    buttons.observe([1, 0], 7)  # The previous episode already returned home.
    assert buttons.status()["triggered_at"] == 7
    buttons.observe([0, 0], 8)
    buttons.observe([0, 1], 9)
    buttons.observe([0, 0], 10)
    buttons.observe([1, 0], 11)
    assert buttons.status()["triggered_at"] == 11


def test_combined_keys_do_not_record_homing_and_need_a_new_gravity_press():
    buttons = ArxButtonSequence()
    buttons.observe([0, 0], 0)
    buttons.arm(1)
    buttons.observe([1, 1], 2)
    buttons.observe([1, 0], 3)
    assert buttons.status()["triggered_at"] is None
    buttons.observe([0, 0], 4)
    buttons.observe([1, 0], 5)
    assert buttons.status()["triggered_at"] == 5
    buttons.observe([0, 1], 6)  # Re-homing before the first valid frame.
    assert buttons.status()["triggered_at"] is None
    buttons.disarm()
    buttons.observe([0, 0], 7)
    buttons.observe([1, 0], 8)
    assert buttons.status()["triggered_at"] is None


def test_initial_held_key_and_short_messages_do_not_trigger():
    buttons = ArxButtonSequence()
    buttons.arm(0)
    buttons.observe([1, 0], 1)  # First message establishes a baseline.
    buttons.observe([], 2)
    buttons.observe([1, 0], 3)
    assert buttons.status()["triggered_at"] is None
    buttons.observe([0, 0], 4)
    buttons.observe([1, 0], 5)
    assert buttons.status()["triggered_at"] == 5


def test_home_during_recording_requests_save_and_is_cleared_for_next_episode():
    buttons = ArxButtonSequence()
    buttons.observe([0, 0], 0)
    buttons.arm(1)
    buttons.observe([0, 1], 2)
    buttons.observe([0, 0], 3)
    buttons.observe([1, 0], 4)
    buttons.recording_started(4)
    assert buttons.status()["save_requested_at"] is None
    buttons.observe([0, 0], 5)
    buttons.observe([0, 1], 6)
    assert buttons.status()["save_requested_at"] == 6
    assert buttons.status()["triggered_at"] == 4
    buttons.observe([0, 0], 7)
    buttons.observe([0, 1], 8)
    assert buttons.status()["save_requested_at"] == 6
    buttons.disarm()
    buttons.arm(9)
    assert buttons.status()["save_requested_at"] is None
    buttons.observe([0, 1], 10)  # Holding the previous episode's key is no new press.
    assert buttons.status()["triggered_at"] is None


def test_internal_enable_updates_baseline_without_starting_an_episode():
    buttons = ArxButtonSequence()
    buttons.observe([0, 0], 0)
    buttons.arm(1)
    buttons.observe([1, 0, 0, 0], 2, ignore=True)
    assert buttons.status()["triggered_at"] is None
    buttons.observe([1, 0], 3)
    assert buttons.status()["triggered_at"] is None
    buttons.observe([0, 0], 4)
    buttons.observe([1, 0], 5)
    assert buttons.status()["triggered_at"] == 5
