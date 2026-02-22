from generator.events import generate_events


def test_generator_is_deterministic_for_seed() -> None:
    a = generate_events("r1", count=30, seed=123)
    b = generate_events("r1", count=30, seed=123)

    for left, right in zip(a, b):
        assert left.session_id == right.session_id
        assert left.robot_id == right.robot_id
        assert left.phase == right.phase
        assert left.torque_nm == right.torque_nm
        assert left.motion_jitter_mm == right.motion_jitter_mm
        assert left.packet_loss_pct == right.packet_loss_pct
        assert left.anomaly_flag == right.anomaly_flag
        assert left.firmware_version == right.firmware_version
