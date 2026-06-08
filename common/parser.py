import re


INT_PATTERN = re.compile(r"^-?\d+$")
FLOAT_PATTERN = re.compile(r"^-?\d+\.\d+$")


def _strip_container(line):
    text = line.strip()
    if not text:
        raise ValueError("Input line cannot be empty")
    if not text.startswith("{") or not text.endswith("}"):
        raise ValueError(f"Invalid record format: {line!r}")
    return text[1:-1].strip()


def _split_fields(content):
    if not content:
        return []
    return [field.strip() for field in content.split(";") if field.strip()]


def _unwrap_field(field_text):
    if not field_text.startswith("(") or not field_text.endswith(")"):
        raise ValueError(f"Invalid field format: {field_text!r}")
    return field_text[1:-1]


def _parse_value(raw_value):
    value = raw_value.strip()

    if len(value) >= 2 and value[0] == '"' and value[-1] == '"':
        return value[1:-1]
    if INT_PATTERN.fullmatch(value):
        return int(value)
    if FLOAT_PATTERN.fullmatch(value):
        return float(value)
    return value


def parse_publication(line):
    """Parse a publication line into a dictionary of field -> value."""
    content = _strip_container(line)
    publication = {}

    for field_text in _split_fields(content):
        parts = [part.strip() for part in _unwrap_field(field_text).split(",", 1)]
        if len(parts) != 2:
            raise ValueError(f"Invalid publication field: {field_text!r}")

        field_name, raw_value = parts
        publication[field_name] = _parse_value(raw_value)

    return publication


def parse_subscription(line):
    """Parse a subscription line into a list of (field, operator, value) tuples."""
    content = _strip_container(line)
    subscription = []

    for field_text in _split_fields(content):
        parts = [part.strip() for part in _unwrap_field(field_text).split(",", 2)]
        if len(parts) != 3:
            raise ValueError(f"Invalid subscription field: {field_text!r}")

        field_name, operator, raw_value = parts
        subscription.append((field_name, operator, _parse_value(raw_value)))

    return subscription
