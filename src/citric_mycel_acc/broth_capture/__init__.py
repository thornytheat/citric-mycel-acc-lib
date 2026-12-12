"""Broth capture subpackage: sampling intake, growth-window trimming, slot masking, and micro-batching."""

from citric_mycel_acc.broth_capture.contracts import (
    FEATURE_NAMES,
    BrothSample,
    CanonicalObservation,
    CaptureReport,
    GrowthWindow,
    MaskedBrothSlot,
    MicroBatchSlice,
)
from citric_mycel_acc.broth_capture.service import (
    BrothCaptureService,
    deduplicate_valid_slots,
    observation_content_digest,
)

__all__ = [
    "FEATURE_NAMES",
    "BrothSample",
    "CanonicalObservation",
    "CaptureReport",
    "GrowthWindow",
    "MaskedBrothSlot",
    "MicroBatchSlice",
    "BrothCaptureService",
    "deduplicate_valid_slots",
    "observation_content_digest",
]
