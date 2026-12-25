"""Ordered deterministic rules evaluated before any LLM call."""

import re
from dataclasses import dataclass
from pathlib import Path

import yaml
from shared_contracts import (
    ClassificationMethod,
    EmailCategory,
    EmailSource,
    Priority,
)

from email_worker.models import (
    ClassificationDecision,
    ParsedEmail,
    RuleOutcome,
    SourcePatterns,
)


@dataclass(frozen=True)
class RuleDefinition:
    """One compiled deterministic email routing rule."""

    name: str
    action: str
    sender_domains: tuple[str, ...]
    sender_exact: tuple[str, ...]
    subject_patterns: tuple[re.Pattern[str], ...]
    sources: tuple[EmailSource, ...]
    category: EmailCategory | None
    priority: Priority | None
    action_required: bool
    summary_template: str | None

    def matches(self, email: ParsedEmail) -> bool:
        sender_email = email.sender_email.lower()
        sender_domain = sender_email.rsplit("@", 1)[-1] if "@" in sender_email else ""
        if self.sender_exact and sender_email not in self.sender_exact:
            return False
        if self.sender_domains and not any(
            sender_domain == domain or sender_domain.endswith(f".{domain}")
            for domain in self.sender_domains
        ):
            return False
        if self.subject_patterns and not any(
            pattern.search(email.subject) is not None for pattern in self.subject_patterns
        ):
            return False
        if self.sources and email.source not in self.sources:
            return False
        return bool(
            self.sender_exact or self.sender_domains or self.subject_patterns or self.sources
        )


class RuleEngine:
    """Load and evaluate ordered YAML rules."""

    def __init__(
        self,
        rules: list[RuleDefinition],
        source_patterns: SourcePatterns,
    ) -> None:
        self._rules = rules
        self.source_patterns = source_patterns

    @classmethod
    def from_file(cls, path: Path) -> "RuleEngine":
        """Load and validate rules from YAML."""

        with path.open(encoding="utf-8") as handle:
            raw_config = yaml.safe_load(handle)
        if not isinstance(raw_config, dict):
            raise ValueError("Rules YAML root must be a mapping")

        source_patterns = SourcePatterns(
            ntu_domains=tuple(str(value) for value in raw_config.get("ntu_domains", [])),
            personal_domains=tuple(str(value) for value in raw_config.get("personal_domains", [])),
        )
        raw_rules = raw_config.get("rules", [])
        if not isinstance(raw_rules, list):
            raise ValueError("rules must be a list")

        compiled: list[RuleDefinition] = []
        for raw_rule in raw_rules:
            if not isinstance(raw_rule, dict):
                raise ValueError("Each rule must be a mapping")
            action = str(raw_rule.get("action", ""))
            if action not in {"classify", "drop"}:
                raise ValueError(f"Unsupported rule action: {action}")
            name = str(raw_rule.get("name", "")).strip()
            if not name:
                raise ValueError("Every rule requires a non-empty name")

            subject_patterns = tuple(
                re.compile(str(pattern)) for pattern in raw_rule.get("subject_regex", [])
            )
            sources = tuple(EmailSource(str(value)) for value in raw_rule.get("source", []))
            category = None
            priority = None
            summary_template = None
            if action == "classify":
                category = EmailCategory(str(raw_rule.get("category", "")))
                priority = Priority(str(raw_rule.get("priority", "")))
                summary_template = str(raw_rule.get("summary_template", "{subject}"))

            compiled.append(
                RuleDefinition(
                    name=name,
                    action=action,
                    sender_domains=tuple(
                        str(value).lower() for value in raw_rule.get("sender_domains", [])
                    ),
                    sender_exact=tuple(
                        str(value).lower() for value in raw_rule.get("sender_exact", [])
                    ),
                    subject_patterns=subject_patterns,
                    sources=sources,
                    category=category,
                    priority=priority,
                    action_required=bool(raw_rule.get("action_required", False)),
                    summary_template=summary_template,
                )
            )
        return cls(compiled, source_patterns)

    def evaluate(self, email: ParsedEmail) -> RuleOutcome | None:
        """Return the first matching rule outcome, or None for LLM fallback."""

        for rule in self._rules:
            if not rule.matches(email):
                continue
            if rule.action == "drop":
                return RuleOutcome(
                    rule_name=rule.name,
                    dropped=True,
                    decision=None,
                )
            if rule.category is None or rule.priority is None:
                raise ValueError(f"Rule {rule.name} is missing classification fields")
            template = rule.summary_template or "{subject}"
            summary = template.format(subject=email.subject)[:200]
            return RuleOutcome(
                rule_name=rule.name,
                dropped=False,
                decision=ClassificationDecision(
                    category=rule.category,
                    priority=rule.priority,
                    summary_zh=summary,
                    action_required=rule.action_required,
                    detected_deadline=None,
                    classification_method=ClassificationMethod.RULE_ENGINE,
                    matched_rule_name=rule.name,
                ),
            )
        return None
