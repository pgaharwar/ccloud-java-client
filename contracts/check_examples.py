"""Check the same examples used by the Java HTTP tests against JSON Schema."""
import json
from datetime import datetime
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker

here = Path(__file__).resolve().parent
schema = json.loads((here / "bid-request-result-v1.schema.json").read_text())
Draft202012Validator.check_schema(schema)
formats = FormatChecker()


@formats.checks("date-time", raises=ValueError)
def valid_datetime(value):
    if isinstance(value, str):
        datetime.strptime(value, "%Y-%m-%dT%H:%M:%S.%fZ")
    return True


validator = Draft202012Validator(schema, format_checker=formats)
sample = json.loads((here.parent / "data/smoke-v1.json").read_text())
golden = (here.parent / "data/smoke-v1.golden.json").read_bytes().rstrip(b"\n")
assert json.dumps(sample, separators=(",", ":")).encode() == golden
validator.validate(sample)
validator.validate({k: v for k, v in sample.items() if k != "run_id"})
for field in schema["required"]:
    assert not validator.is_valid({k: v for k, v in sample.items() if k != field}), field
for overrides in json.loads((here / "invalid-fields.json").read_text()):
    assert not validator.is_valid(sample | overrides), overrides
print("Schema, compact bytes, optional run ID and invalid examples passed")
