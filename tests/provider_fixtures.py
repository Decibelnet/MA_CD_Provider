"""Minimal Music Assistant substitutes for isolated provider tests."""
from __future__ import annotations

import hashlib
import importlib.util
import sys
import types
from contextlib import contextmanager
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4


class ContentType(str, Enum):
    PCM_S16LE = "pcm_s16le"


class MediaType(str, Enum):
    TRACK = "track"


class ProviderFeature(str, Enum):
    BROWSE = "browse"


class StreamType(str, Enum):
    CUSTOM = "custom"


@dataclass(frozen=True)
class AudioFormat:
    content_type: ContentType
    codec_type: ContentType
    sample_rate: int
    bit_depth: int
    channels: int


@dataclass(frozen=True)
class ProviderMapping:
    item_id: str
    provider_domain: str
    provider_instance: str
    available: bool
    audio_format: AudioFormat | None = None


@dataclass
class Album:
    item_id: str
    provider: str
    name: str
    provider_mappings: set[ProviderMapping]


@dataclass
class Track:
    item_id: str
    provider: str
    name: str
    duration: int
    track_number: int
    disc_number: int
    album: Album
    provider_mappings: set[ProviderMapping]


class BrowseFolder:
    pass


@dataclass
class StreamDetails:
    provider: str
    item_id: str
    audio_format: AudioFormat
    media_type: MediaType
    stream_type: StreamType
    duration: int
    allow_seek: bool
    can_seek: bool
    data: dict


class MusicProvider:
    def __init__(self, mass, manifest, config, supported_features):
        self.mass = mass
        self.manifest = manifest
        self.config = config
        self.domain = manifest.domain
        self.instance_id = config.instance_id
        self.supported_features = supported_features

    async def unload(self, is_removed: bool = False) -> None:
        pass


TOC = (
    "  10. 4504 [01:00.04] 0 [00:00.00]\n"
    "  11. 11825 [02:37.50] 4504 [01:00.04]\n"
    "  12. 5362 [01:11.37] 16329 [03:37.54]\n"
)
EXPECTED_DISC_ID = hashlib.sha256(TOC.encode()).hexdigest()[:12]


def _dependencies():
    modules = {}
    for name in ("music_assistant_models", "music_assistant",
                 "music_assistant.models"):
        module = types.ModuleType(name)
        module.__path__ = []
        modules[name] = module

    for name, classes in (
        ("music_assistant_models.enums",
         (ContentType, MediaType, ProviderFeature, StreamType)),
        ("music_assistant_models.media_items",
         (AudioFormat, Album, BrowseFolder, ProviderMapping, Track)),
        ("music_assistant_models.streamdetails", (StreamDetails,)),
        ("music_assistant.models.music_provider", (MusicProvider,)),
    ):
        module = types.ModuleType(name)
        for cls in classes:
            setattr(module, cls.__name__, cls)
        modules[name] = module

    for name, module in modules.items():
        parent, _, child = name.rpartition(".")
        if parent in modules:
            setattr(modules[parent], child, module)
    return modules


@contextmanager
def load_provider():
    """Execute real provider source; restore dependencies before yielding."""
    name = f"_audio_cd_provider_test_{uuid4().hex}"
    path = Path(__file__).resolve().parents[1] / "audio_cd" / "__init__.py"
    spec = importlib.util.spec_from_file_location(
        name, path, submodule_search_locations=[str(path.parent)]
    )
    if spec is None or spec.loader is None:
        raise ImportError(f"Cannot load provider from {path}")
    module = importlib.util.module_from_spec(spec)
    dependencies = _dependencies()
    missing = object()
    previous = {key: sys.modules.get(key, missing) for key in dependencies}
    sys.modules[name] = module
    try:
        sys.modules.update(dependencies)
        try:
            spec.loader.exec_module(module)
        finally:
            for key, original in previous.items():
                if original is missing:
                    sys.modules.pop(key, None)
                else:
                    sys.modules[key] = original
        # Fail closed if a test accidentally attempts real device I/O.
        with patch("asyncio.create_subprocess_exec",
                   side_effect=AssertionError("Unexpected real subprocess")), \
             patch("os.open",
                   side_effect=AssertionError("Unexpected real os.open")):
            yield module
    finally:
        for key in tuple(sys.modules):
            if key == name or key.startswith(name + "."):
                sys.modules.pop(key, None)
