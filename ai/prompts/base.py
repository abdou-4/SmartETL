"""Prompt foundations (Phase 4.0).

Only infrastructure - no domain logic. Phase 4.1+ (schema mapping,
transformation recommendations, quality explanations) will define their own
prompts on top of :class:`PromptTemplate`; nothing here implements those
features.

Security rules for every prompt built from this module:

- system instructions describe the task, never the environment;
- user content must never include source records, DSNs, credentials or
  file paths from the local machine;
- the built-in integration-test prompt below contains no user data at all.
"""

from __future__ import annotations

from dataclasses import dataclass, field


class PromptError(ValueError):
    """A prompt template was called with missing or unknown placeholders."""


@dataclass(frozen=True)
class PromptTemplate:
    """A named prompt with strict, explicit placeholders.

    ``format()`` is deliberately strict: missing values raise instead of
    silently sending a half-filled prompt to a paid API. Placeholders use
    ``{name}`` syntax; literal braces are written ``{{`` / ``}}``.
    """

    name: str
    system_instructions: str
    user_template: str
    description: str = ""
    placeholders: tuple[str, ...] = field(default=())

    def format(self, **values) -> tuple[str, str]:
        """Return ``(system_instructions, rendered_user_content)``.

        Raises :class:`PromptError` when a declared placeholder is missing
        or an unknown value is passed - typos must not reach the API.
        """
        missing = [name for name in self.placeholders if name not in values]
        if missing:
            raise PromptError(
                f"Prompt '{self.name}' is missing values for: "
                f"{', '.join(missing)}.")
        unknown = set(values) - set(self.placeholders)
        if unknown:
            raise PromptError(
                f"Prompt '{self.name}' received unexpected values: "
                f"{', '.join(sorted(unknown))}.")
        rendered = self.user_template
        for name in self.placeholders:
            rendered = rendered.replace("{" + name + "}", str(values[name]))
        return self.system_instructions, rendered


# --------------------------------------------------------------------------- #
# Built-in prompts shipped with Phase 4.0
# --------------------------------------------------------------------------- #

# The integration-test task (AI Settings test panel): a tiny structured
# request that exercises generation + structured parsing without any user
# data. May consume API quota - the interface says so next to the button.
STRUCTURED_TEST_TEMPLATE = PromptTemplate(
    name="structured_test",
    system_instructions=(
        "You are a connection-test endpoint of a data engineering tool. "
        "Answer with exactly the requested JSON object and nothing else."),
    user_template=(
        'Return a JSON object with exactly these keys: "status" (the string '
        '"ok") and "message" (one short English sentence confirming you '
        'responded). No other keys, no extra text.'),
    description="Built-in AI Settings integration test (no user data).",
    placeholders=(),
)
