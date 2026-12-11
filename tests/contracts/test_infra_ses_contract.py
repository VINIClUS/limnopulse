import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
TEMPLATES = ROOT / "testdata" / "infra" / "ses_feedback_templates.json"
SES_TF = ROOT / "infra" / "opentofu" / "ses.tf"
TARGET = re.compile(r'^resource "aws_cloudwatch_event_target" "(\w+)" \{$', re.MULTILINE)


def _targets() -> dict[str, str]:
    text = SES_TF.read_text(encoding="utf-8")
    starts = [(match.group(1), match.end()) for match in TARGET.finditer(text)]
    bodies: dict[str, str] = {}
    for name, start in starts:
        following = text.find("\nresource ", start)
        bodies[name] = text[start : following if following >= 0 else len(text)]
    return bodies


def _transformer(body: str) -> dict[str, object]:
    paths = re.search(r"\n    input_paths = \{\n(.*?)\n    \}\n", body, re.DOTALL)
    template = re.search(r"\n    input_template = <<-JSON\n(.*?)\n    JSON\n", body, re.DOTALL)
    assert paths is not None and template is not None, body
    return {
        "input_paths": dict(
            re.findall(r'^\s*(\w+)\s*=\s*"([^"]*)"$', paths.group(1), re.MULTILINE)
        ),
        "input_template": template.group(1).strip(),
    }


def test_every_input_transformer_is_a_template_the_feedback_parser_accepts() -> None:
    expected = json.loads(TEMPLATES.read_text(encoding="utf-8"))
    deployed = {
        name: _transformer(body)
        for name, body in _targets().items()
        if "input_transformer {" in body
    }

    assert deployed == expected
