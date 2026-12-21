from src.core.config import UniverseTierSettings
from src.research.contracts import Policy
from src.research.gates import assess


def test_policy_identity_uses_settings_and_detects_downside():
    tiers = UniverseTierSettings(
        core_enabled=False,
        core_enter_rank=2,
        core_exit_rank=3,
        core_warmup_sessions=20,
        follow_sessions=3,
        downside_enabled=False,
    )
    baseline = Policy("reference", tiers)
    assert assess(baseline, Policy("renamed", tiers.model_copy()))[0] == "BLOCKED"
    changed = Policy("reference", tiers.model_copy(update={"downside_enabled": True}))
    assert assess(baseline, changed)[0] == "FAIL"
