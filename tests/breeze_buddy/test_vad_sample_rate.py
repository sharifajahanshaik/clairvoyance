"""The VAD runs at the pipeline's input rate, never a pinned one.

Telephony audio reaches the pipeline resampled from the carrier's 8 kHz to
16 kHz (pipecat's serializers resample to the StartFrame's rate). pipecat's
VAD resolves its rate as ``_init_sample_rate or frame.audio_in_sample_rate``,
so a VAD built with ``sample_rate=8000`` kept reading 16 kHz audio as 8 kHz:
Silero heard every call at half speed and missed most short replies.
"""

import pytest
from pipecat.audio.vad.vad_analyzer import VADParams

import app.ai.voice.agents.breeze_buddy.template.vad as vad_mod

PIPELINE_INPUT_RATE = 16000  # pipecat's PipelineParams default; we never change it


@pytest.fixture
def vad_enabled(monkeypatch):
    async def enabled():
        return True

    async def params(_template):
        return VADParams()

    monkeypatch.setattr(vad_mod, "BREEZE_BUDDY_ENABLE_VAD", enabled)
    monkeypatch.setattr(vad_mod, "build_daily_vad_params", params)
    monkeypatch.setattr(vad_mod, "build_telephony_vad_params", params)


@pytest.mark.parametrize("is_daily_mode", [False, True], ids=["telephony", "daily"])
async def test_vad_takes_the_pipeline_rate(vad_enabled, is_daily_mode):
    analyzer, _ = await vad_mod.create_vad_analyzer(is_daily_mode=is_daily_mode)

    assert analyzer is not None
    assert analyzer._init_sample_rate is None
    # What pipecat's VADController does with the StartFrame.
    analyzer.set_sample_rate(PIPELINE_INPUT_RATE)
    assert analyzer.sample_rate == PIPELINE_INPUT_RATE
