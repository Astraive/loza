"""Compatibility shim re-exporting configuration symbols from ``loza.core.config``."""

from __future__ import annotations

from ..core.config import (
    AsyncConfig,
    CamelCaseKeys,
    CanonicalWins,
    Config,
    DeliveryFailureHandler,
    ErrorOnDuplicate,
    ExpandDotKeys,
    FieldNamingConfig,
    FirstWins,
    KeepBoth,
    LastWins,
    PreserveDotKeys,
    SecurityConfig,
    SnakeCaseKeys,
    StatsHandler,
    StrictModeEnforce,
    StrictModeOff,
    StrictModeWarn,
    UserWins,
    load_layered_config,
    new_client,
)
from ..core.config import (
    _PRESET_TRUE as _PRESET_TRUE,
)
from ..core.config import (
    _UNSET_WARN as _UNSET_WARN,
)
from ..core.config import (
    _apply_env_vars as _apply_env_vars,
)
from ..core.config import (
    _build_validated_config as _build_validated_config,
)
from ..core.config import (
    _config_from_mapping as _config_from_mapping,
)
from ..core.config import (
    _find_defaults_path as _find_defaults_path,
)
from ..core.config import (
    _find_user_config_path as _find_user_config_path,
)
from ..core.config import (
    _merge_code_config as _merge_code_config,
)
from ..core.config import (
    _merge_dicts as _merge_dicts,
)
from ..core.config import (
    _merge_file_config as _merge_file_config,
)
from ..core.config import (
    _parse_scalar as _parse_scalar,
)
from ..core.config import (
    _parse_simple_yaml as _parse_simple_yaml,
)
from ..core.config import (
    _resolve_unset as _resolve_unset,
)
from ..core.config import (
    _strip_inline_comment as _strip_inline_comment,
)
from ..core.config import (
    _Unset as _Unset,
)
from ..core.config import (
    _UNSET_CANONICAL as _UNSET_CANONICAL,
)
from ..core.config import (
    _UNSET_FALSE as _UNSET_FALSE,
)

__all__ = [
    "StrictModeWarn",
    "StrictModeEnforce",
    "StrictModeOff",
    "CanonicalWins",
    "UserWins",
    "FirstWins",
    "LastWins",
    "KeepBoth",
    "ErrorOnDuplicate",
    "ExpandDotKeys",
    "PreserveDotKeys",
    "SnakeCaseKeys",
    "CamelCaseKeys",
    "StatsHandler",
    "DeliveryFailureHandler",
    "AsyncConfig",
    "SecurityConfig",
    "FieldNamingConfig",
    "Config",
    "load_layered_config",
    "new_client",
]
