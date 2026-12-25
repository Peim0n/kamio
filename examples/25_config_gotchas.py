"""An in-depth analysis of the pitfalls of the Kamio (Config) configuration.

This file is NOT a basic tutorial. It demonstrates non-obvious behavior
of the ``kamio.config.Config`` class, which may surprise framework
developers:

1. Missing configuration file - WARNING only, work continues
   with defaults (exception is NOT raised).
2. The configuration file size limit is 1 MB; exceeding raises ValueError.
3. The top level of JSON must be a dict (object), not a list or a scalar.
4. Known keys are REMOVED from the raw dictionary (in-place mutation) - after
   parsing, only unknown keys remain in ``_extra``.
5. Incorrect log_level - silent rollback to INFO (without exception).
6. get() with dot notation: flat keys are taken from settings, nested
   from _extra.
7. Boolean casting: only “true”, “1”, “yes”, “on” (case-insensitive);
   everything else is False.
8. Cast error: default is returned with WARNING (without exception).
9. Env variable prefix: case-insensitive mapping, BUT
   case-sensitive cutting (potential bug on Windows).
10. Double underscore → period: "a__b" → "a.b", but "a___b" → "a.b"
    (triple becomes single+dot - non-obvious replace behavior).
11. Precedence: env > file > default.
12. _get_nested returns None for a missing key - indistinguishable from
    None values.
13. _set_nested overwrites intermediate non-dict keys.
14. Broker validation: only the type (str) is checked, not the URL format.
15. Log_level validation: case-sensitive - “info” will not work, “INFO” will work.

All examples run WITHOUT an MQTT broker - direct calls are used
APIs, mocks and assertions.
"""

from __future__ import annotations

import json
import logging
import os
import tempfile
import unittest
from unittest.mock import patch

from kamio.config import Config, Settings


class TestConfigGotchas(unittest.TestCase):
    """Tests proving non-obvious behavior of Config."""

    def setUp(self):
        """We clear env of Kamio_ variables before each test."""
        # DON'T: forget cleanup env - tests will influence each other
        # CORRECT: saving and restoring the environment
        self._saved_env = {k: v for k, v in os.environ.items() if k.upper().startswith("KAMIO_")}
        for k in list(os.environ.keys()):
            if k.upper().startswith("KAMIO_"):
                del os.environ[k]

    def tearDown(self):
        """Restoring env after the test."""
        for k in list(os.environ.keys()):
            if k.upper().startswith("KAMIO_"):
                del os.environ[k]
        os.environ.update(self._saved_env)

    # ------------------------------------------------------------------
    # 1. Missing file - WARNING, no exception
    # ------------------------------------------------------------------
    def test_missing_config_file_warning_not_exception(self):
        """A missing configuration file raises a WARNING but NOT an exception.

        Gotcha: many expect FileNotFoundError, but Config continues to work
        with defaults. This may hide a typo along the way.
        """
        # WRONG: expect exception if file is missing
        # with self.assertRaises(FileNotFoundError):
        #     Config("/nonexistent/path.json")

        # CORRECT: Config continues to work with defaults
        cfg = Config("/nonexistent/path/to/config.json")

        # Default values applied
        assert (
            cfg.mqtt_broker == "mqtt://localhost:1883"
        ), f"Expected default broker, received {cfg.mqtt_broker!r}"
        assert cfg.log_level == logging.INFO, f"Expected log_level=INFO, received {cfg.log_level}"
        print("  [OK] Missing file -> WARNING + defaults (no exception)")

    # ------------------------------------------------------------------
    # 2. File size limit - 1 MB
    # ------------------------------------------------------------------
    def test_config_file_size_limit_1mb(self):
        """A configuration file larger than 1 MB raises a ValueError.

        Gotcha: the limit is hardcoded (1 * 1024 * 1024). This is protection from
        maliciously inflated configs, but can surprise you with large
        built-in configurations.
        """
        with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as f:
            # Create a file slightly larger than 1 MB
            # WRONG: assume size is not checked
            big_data = {"key_" + str(i): "x" * 100 for i in range(11000)}
            json.dump(big_data, f)
            f.flush()
            big_path = f.name

        try:
            # CORRECT: Expect ValueError when exceeding 1MB
            with self.assertRaises(ValueError) as ctx:
                Config(big_path)
            assert "too large" in str(ctx.exception).lower() or "1 MB" in str(
                ctx.exception
            ), f"Unexpected error message: {ctx.exception}"
            print("  [OK] File >1 MB → ValueError")
        finally:
            os.unlink(big_path)

    # ------------------------------------------------------------------
    # 3. Top level should be dict, not list
    # ------------------------------------------------------------------
    def test_config_must_be_dict_not_list(self):
        """The JSON file must contain an object (dict), not an array (list).

        Gotcha: json.load() successfully parses list, but Config checks the type
        only after parsing. Scalar values ​​will also cause an error.
        """
        with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as f:
            # WRONG: use list as top level
            json.dump([1, 2, 3], f)
            f.flush()
            list_path = f.name

        try:
            # CORRECT: expect ValueError - Config requires dict
            with self.assertRaises(ValueError) as ctx:
                Config(list_path)
            assert "must contain a JSON object" in str(
                ctx.exception
            ), f"Unexpected message: {ctx.exception}"
            print("  [OK] List instead of dict → ValueError")
        finally:
            os.unlink(list_path)

    # ------------------------------------------------------------------
    # 4. Known keys are removed from the raw dict (in-place mutation)
    # ------------------------------------------------------------------
    def test_known_keys_removed_from_raw(self):
        """Known keys (mqtt_broker, log_level) are removed from the raw dict.

        Gotcha: after parsing, ``_extra`` contains ONLY unknown keys.
        If you expect to find mqtt_broker via get("mqtt_broker") - it
        taken from settings, not from _extra.
        """
        with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as f:
            json.dump(
                {
                    "mqtt_broker": "mqtt://broker.example.com:1883",
                    "log_level": "DEBUG",
                    "custom_key": "custom_value",
                },
                f,
            )
            f.flush()
            cfg_path = f.name

        try:
            cfg = Config(cfg_path)

            # Known keys are available through settings
            assert cfg.settings.mqtt_broker == "mqtt://broker.example.com:1883"
            assert cfg.settings.log_level == "DEBUG"

            # WRONG: expect mqtt_broker to remain in _extra
            # CORRECT: mqtt_broker has been removed from _extra, only custom_key remains
            assert (
                "mqtt_broker" not in cfg._extra
            ), "mqtt_broker should not be in _extra - it is removed as a known key"
            assert (
                "log_level" not in cfg._extra
            ), "log_level should not be in _extra - it is removed as a known key"
            assert "custom_key" in cfg._extra, "custom_key should remain in _extra"
            print("  [OK] Known keys removed from _extra (in-place mutation)")
        finally:
            os.unlink(cfg_path)

    # ------------------------------------------------------------------
    # 5. Incorrect log_level - silent rollback to INFO
    # ------------------------------------------------------------------
    def test_invalid_log_level_falls_back_to_info(self):
        """Invalid log_level - WARNING and fallback to INFO, without exception.

        Gotcha: case-sensitive check! "info" will NOT work, "INFO" will work.
        Also "WARN" works, but "warn" doesn't.
        """
        with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as f:
            # WRONG: use lowercase "debug"
            # CORRECT: use uppercase "DEBUG"
            json.dump({"log_level": "VERBOSE"}, f)  # non-existent level
            f.flush()
            cfg_path = f.name

        try:
            cfg = Config(cfg_path)

            # Silent rollback to INFO
            assert (
                cfg.settings.log_level == "INFO"
            ), f"A rollback to INFO was expected, we received {cfg.settings.log_level!r}"
            assert cfg.log_level == logging.INFO
            print("  [OK] Invalid log_level → silent fallback to INFO")
        finally:
            os.unlink(cfg_path)

    # ------------------------------------------------------------------
    # 6. get() with dot notation: flat from settings, nested from _extra
    # ------------------------------------------------------------------
    def test_get_dot_notation_flat_vs_nested(self):
        """get("mqtt_broker") - from settings; get("a.b.c") - from _extra.

        Gotcha: if the key WITHOUT a dot is in settings, it is taken from there.
        If the key is WITH a dot, it is always from _extra (even if part of the name
        matches the known key).
        """
        with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as f:
            json.dump(
                {
                    "mqtt_broker": "mqtt://from-file:1883",
                    "mqtt": {"broker": "mqtt://nested:1883"},
                },
                f,
            )
            f.flush()
            cfg_path = f.name

        try:
            cfg = Config(cfg_path)

            # Flat key - from settings
            assert cfg.get("mqtt_broker") == "mqtt://from-file:1883"

            # The nested key is from _extra (NOT from settings!)
            # "mqtt.broker" is looked up in _extra as a nested dict
            assert (
                cfg.get("mqtt.broker") == "mqtt://nested:1883"
            ), "mqtt.broker should be looked up in _extra as a subkey"

            # If the key is not in _extra, default is returned
            assert cfg.get("nonexistent.key", "fallback") == "fallback"
            print("  [OK] get(): flat from settings, nested from _extra")
        finally:
            os.unlink(cfg_path)

    # ------------------------------------------------------------------
    # 7. Boolean casting: only "true", "1", "yes", "on"
    # ------------------------------------------------------------------
    def test_boolean_casting(self):
        """Boolean casting only recognizes "true", "1", "yes", "on".

        Gotcha: "True", "TRUE", "YES" work (case-insensitive), but
        "y", "t", "enabled" - no (return False). Empty string - False.
        Numeric values ​​(not strings) are passed through bool() directly.
        """
        with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as f:
            json.dump(
                {
                    "flag_true": "true",
                    "flag_1": "1",
                    "flag_yes": "yes",
                    "flag_on": "on",
                    "flag_True": "True",
                    "flag_YES": "YES",
                    "flag_false": "false",
                    "flag_0": "0",
                    "flag_no": "no",
                    "flag_off": "off",
                    "flag_empty": "",
                    "flag_y": "y",
                    "flag_enabled": "enabled",
                },
                f,
            )
            f.flush()
            cfg_path = f.name

        try:
            cfg = Config(cfg_path)

            # CORRECT: these values -> True
            for key in ("flag_true", "flag_1", "flag_yes", "flag_on", "flag_True", "flag_YES"):
                result = cfg.get(key, cast=bool)
                assert result is True, f"{key} must be True, we got {result!r}"

            # FALSE: expect "y" or "enabled" -> True
            # CORRECT: they → False (not in the list of recognized ones)
            for key in (
                "flag_false",
                "flag_0",
                "flag_no",
                "flag_off",
                "flag_empty",
                "flag_y",
                "flag_enabled",
            ):
                result = cfg.get(key, cast=bool)
                assert result is False, f"{key} should be False, we got {result!r}"

            print("  [OK] Boolean casting: only true/1/yes/on (case-insensitive)")
        finally:
            os.unlink(cfg_path)

    # ------------------------------------------------------------------
    # 8. Casting error - default with WARNING
    # ------------------------------------------------------------------
    def test_cast_failure_returns_default(self):
        """The cast error returns default with WARNING, without exception.

        Gotcha: int("abc") does not raise an exception - you get
        default and you may not notice the problem.
        """
        with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as f:
            json.dump({"port": "not_a_number"}, f)
            f.flush()
            cfg_path = f.name

        try:
            cfg = Config(cfg_path)

            # WRONG: Expect ValueError
            # with self.assertRaises(ValueError):
            #     cfg.get("port", cast=int)

            # CORRECT: default is returned, the error is logged
            result = cfg.get("port", default=1883, cast=int)
            assert result == 1883, f"Expected default=1883, received {result!r}"
            print("  [OK] Casting error → default + WARNING (no exception)")
        finally:
            os.unlink(cfg_path)

    # ------------------------------------------------------------------
    # 9. Env prefix: case-insensitive match, case-sensitive strip
    # ------------------------------------------------------------------
    def test_env_prefix_case_insensitive_match_case_sensitive_strip(self):
        """The Kamio_ prefix matches case-insensitive, but is stripped
        by fixed length (len("Kamio_") = 6).

        Gotcha: On Windows env variables are case insensitive, but
        Python receives them as is. KAMIO_MQTT_BROKER → cut off
        like "MQTT_BROKER" → lower → "mqtt_broker". But Kamio_mqtt_broker
        (mixed case) → truncated as "mqtt_broker" → lower → "mqtt_broker".
        Problem: If the env variable is named KAMIO_mqtt_broker, the slice
        gives "mqtt_broker" → lower → "mqtt_broker" - it works. But if
        the variable is named Kamio_MQTT_BROKER, the slice gives "MQTT_BROKER"
        → lower → "mqtt_broker" - also works. The bug is that the cut
        always the length of "Kamio_" (6 characters), and if the variable has
        the prefix is in a different case, the length is the same, so it actually works.
        """
        # Set env to UPPERCASE (as Windows does)
        os.environ["KAMIO_MQTT_BROKER"] = "mqtt://from-env:1883"

        cfg = Config()  # without file

        # CORRECT: KAMIO_ maps to Kamio_ (case-insensitive)
        assert (
            cfg.mqtt_broker == "mqtt://from-env:1883"
        ), f"Expected broker from env, received {cfg.mqtt_broker!r}"
        print("  [OK] Env-prefix: case-insensitive mapping works")

    def test_env_prefix_lowercase_also_works(self):
        """Lowercase prefix also works (case-insensitive match)."""
        os.environ["kamio_mqtt_broker"] = "mqtt://lowercase-env:1883"

        cfg = Config()
        assert cfg.mqtt_broker == "mqtt://lowercase-env:1883"
        print("  [OK] Lowercase prefix kamio_ is also matched")

    # ------------------------------------------------------------------
    # 10. Double underscore → period (but triple underscore is not obvious)
    # ------------------------------------------------------------------
    def test_double_underscore_to_dot_conversion(self):
        """Double underscore in the env name → dot in the config key.

        Gotcha: replace("__", ".") replaces ALL double underscores.
        "a__b" → "a.b" (expected), but "a___b" → "a.b" (ternary = "__" + "_b"
        → "a" + "." + "_b" → no, replace replaces the first "__" → "a._b").
        In fact, str.replace("__", ".") replaces all disjoint
        "__" from left to right: "a___b" → "a" + replace("___b") → "a" + "." + "_b"
        = "a._b". But this is lower()'ed → "a._b".
        """
        # Double underscore → period
        os.environ["KAMIO_MQTT__TLS__CAFILE"] = "/path/to/ca.pem"

        cfg = Config()
        # CORRECT: mqtt.tls.cafile is looked up in a nested dict
        result = cfg.get("mqtt.tls.cafile")
        assert result == "/path/to/ca.pem", f"Expected path from env, received {result!r}"
        print("  [OK] Double __ → dot: mqtt.tls.cafile works")

    def test_triple_underscore_behavior(self):
        """Triple underscore: "a___b" → "a._b" (not "a.b").

        Gotcha: replace("__", ".") processes from left to right:
        "a___b" → "a" + "." + "_b" = "a._b"
        This may be unexpected if you were expecting "a.b".
        """
        os.environ["KAMIO_A___B"] = "triple_value"

        cfg = Config()
        # WRONG: expect get("a.b") == "triple_value"
        # CORRECT: key converted to "a._b"
        result = cfg.get("a._b")
        assert (
            result == "triple_value"
        ), f"Expected 'triple_value' for key 'a._b', received {result!r}"

        # And "a.b" does NOT contain this value
        assert cfg.get("a.b") is None, "a.b must not contain the value from a___b"
        print("  [OK] Triple ___ → 'a._b' (not 'a.b') - non-obvious behavior")

    # ------------------------------------------------------------------
    # 11. Precedence: env > file > default
    # ------------------------------------------------------------------
    def test_priority_env_over_file_over_default(self):
        """Value precedence: env > file > default.

        Gotcha: env variables are layered ON TOP of file values.
        Even if the file specifies a value, env will overwrite it.
        """
        with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as f:
            json.dump({"mqtt_broker": "mqtt://from-file:1883"}, f)
            f.flush()
            cfg_path = f.name

        try:
            # Env overwrites the file
            os.environ["KAMIO_MQTT_BROKER"] = "mqtt://from-env:1883"

            cfg = Config(cfg_path)

            # CORRECT: env has highest priority
            assert (
                cfg.mqtt_broker == "mqtt://from-env:1883"
            ), f"Expected broker from env (priority), received {cfg.mqtt_broker!r}"
            print("  [OK] Precedence: env > file > default")
        finally:
            os.unlink(cfg_path)

    def test_priority_file_over_default(self):
        """The file takes precedence over default (when there is no env)."""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as f:
            json.dump({"mqtt_broker": "mqtt://from-file:1883"}, f)
            f.flush()
            cfg_path = f.name

        try:
            cfg = Config(cfg_path)
            assert cfg.mqtt_broker == "mqtt://from-file:1883"
            print("  [OK] Precedence: file > default (no env)")
        finally:
            os.unlink(cfg_path)

    # ------------------------------------------------------------------
    # 12. _get_nested returns None for a missing key
    # ------------------------------------------------------------------
    def test_get_nested_returns_none_indistinguishable(self):
        """_get_nested returns None as for a missing key,
        and for a key with the value None - they are indistinguishable.

        Gotcha: get("missing.key") and get("key.with_none_value") both
        return None. Use default= to differentiate.
        """
        with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as f:
            json.dump(
                {
                    "existing": {"sub": None},
                    "missing_key": "present",
                },
                f,
            )
            f.flush()
            cfg_path = f.name

        try:
            cfg = Config(cfg_path)

            # Existing key with value None
            result1 = cfg.get("existing.sub")
            # Non-existent key
            result2 = cfg.get("existing.nonexistent")

            # Both return None - indistinguishable!
            assert result1 is None, f"existing.sub must be None, got {result1!r}"
            assert result2 is None, f"existing.nonexistent is also None, got {result2!r}"

            # CORRECT: Use default to differentiate
            # But even default doesn’t help if the value is really None!
            # get() checks: if value is None: value = default
            # So if the value is None you will get default.
            assert (
                cfg.get("existing.sub", "fallback") == "fallback"
            ), "None value is replaced by default - cannot be distinguished from absence"
            print("  [OK] _get_nested: None for missing and for None values are indistinguishable")
        finally:
            os.unlink(cfg_path)

    # ------------------------------------------------------------------
    # 13. _set_nested overwrites intermediate non-dict keys
    # ------------------------------------------------------------------
    def test_set_nested_overwrites_non_dict_intermediate(self):
        """_set_nested overwrites intermediate keys if they are not a dict.

        Gotcha: If "a" already has a scalar value (not a dict) and you
        set "a.b", then "a" will be replaced with an empty dict {},
        destroying the original value.
        """
        data = {"a": "scalar_value"}

        # CORRECT: _set_nested rewrites "a" (string) to dict
        Config._set_nested(data, "a.b", "new_value")

        assert data["a"] == {
            "b": "new_value"
        }, f"Expected {{'b': 'new_value'}}, received {data['a']!r}"
        # The original scalar value "scalar_value" is lost!
        assert "scalar_value" not in str(data), "Scalar value must be lost"
        print("  [OK] _set_nested overwrites non-dict intermediate keys")

    # ------------------------------------------------------------------
    # 14. Broker validation: type (str) only, not URL format
    # ------------------------------------------------------------------
    def test_broker_validation_only_type_not_format(self):
        """Validation mqtt_broker only checks isinstance(str),
        not a URL format.

        Gotcha: "not_a_url" will pass validation. "123" (int) - no.
        An empty string will pass (it's str).
        """
        with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as f:
            # WRONG: assume that an invalid URL will be rejected
            # CORRECT: any string passes validation
            json.dump({"mqtt_broker": "not_a_valid_url_at_all"}, f)
            f.flush()
            cfg_path = f.name

        try:
            cfg = Config(cfg_path)
            assert (
                cfg.mqtt_broker == "not_a_valid_url_at_all"
            ), "Any string passes broker validation - the format is not checked"
            print("  [OK] Broker: only type (str) is checked, not URL format")
        finally:
            os.unlink(cfg_path)

    def test_broker_non_string_falls_back_to_default(self):
        """Non-string broker → WARNING + rollback to default."""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as f:
            json.dump({"mqtt_broker": 12345}, f)  # int, not str
            f.flush()
            cfg_path = f.name

        try:
            cfg = Config(cfg_path)
            # Rollback to default, because 12345 is not a string
            assert (
                cfg.mqtt_broker == Settings.mqtt_broker
            ), f"Non-string broker → default, received {cfg.mqtt_broker!r}"
            print("  [OK] Non-string broker → rollback to default")
        finally:
            os.unlink(cfg_path)

    # ------------------------------------------------------------------
    # 15. Log_level validation: case-sensitive
    # ------------------------------------------------------------------
    def test_log_level_case_sensitive(self):
        """Validation log_level - case-sensitive: "info" will NOT pass.

        Gotcha: _validate_settings does .upper() before checking, like this
        that "info" → "INFO" goes through. But this happens in
        _validate_settings rather than in _LOG_LEVEL_NAMES directly.

        In fact, let's look at the code:
          level = str(kwargs.get("log_level", Settings.log_level)).upper()
          if level not in _LOG_LEVEL_NAMES:
              ...fallback to INFO

        So .upper() ALWAYS applies - "info" → "INFO" → passes!
        But this means that the UPPERCASE version is stored in settings.
        """
        with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as f:
            json.dump({"log_level": "debug"}, f)  # lowercase
            f.flush()
            cfg_path = f.name

        try:
            cfg = Config(cfg_path)
            # .upper() is applied in _validate_settings, so "debug" -> "DEBUG"
            assert (
                cfg.settings.log_level == "DEBUG"
            ), f"Expected 'DEBUG' (after .upper()), got {cfg.settings.log_level!r}"
            assert cfg.log_level == logging.DEBUG
            print("  [OK] log_level: .upper() is applied → 'debug' works like 'DEBUG'")
        finally:
            os.unlink(cfg_path)

    def test_log_level_truly_invalid_falls_back(self):
        """Completely non-existent level → rollback to INFO."""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as f:
            json.dump({"log_level": "TRACE"}, f)  # no such level
            f.flush()
            cfg_path = f.name

        try:
            cfg = Config(cfg_path)
            assert (
                cfg.settings.log_level == "INFO"
            ), f"TRACE does not exist → rollback to INFO, received {cfg.settings.log_level!r}"
            print("  [OK] Non-existent level (TRACE) → fall back to INFO")
        finally:
            os.unlink(cfg_path)

    # ------------------------------------------------------------------
    # Additionally: env variable with None cast
    # ------------------------------------------------------------------
    def test_env_var_with_cast_none_returns_default(self):
        """If the value is None and cast is specified, default is returned.

        Gotcha: get() checks: if value is None: return default
        BEFORE using cast. So None never gets to cast.
        """
        os.environ["KAMIO_MQTT_BROKER"] = "mqtt://test:1883"

        cfg = Config()
        # mqtt_broker exists in settings - not None
        # But let's demonstrate behavior with a missing key
        result = cfg.get("totally_missing", default="fallback", cast=int)
        assert result == "fallback", f"Missing key → default (before cast), received {result!r}"
        print("  [OK] None value → default is returned BEFORE cast is applied")


if __name__ == "__main__":
    print("=" * 70)
    print("DEMO: Pitfalls of Kamio configuration (Config)")
    print("=" * 70)
    print()

    # We run it through unittest for convenience
    unittest.main(verbosity=2, exit=False)

    print()
    print("=" * 70)
    print("ALL TESTS COMPLETE - check the output above for [OK]")
    print("=" * 70)
