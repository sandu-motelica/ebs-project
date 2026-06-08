OPERATORS = {
    "=": lambda left, right: left == right,
    "<": lambda left, right: left < right,
    ">": lambda left, right: left > right,
    "<=": lambda left, right: left <= right,
    ">=": lambda left, right: left >= right,
}


def match_condition(publication, condition):
    """Return True when a single subscription condition matches the publication."""
    field_name, operator, expected_value = condition

    if field_name not in publication:
        return False
    if operator not in OPERATORS:
        raise ValueError(f"Unsupported operator: {operator!r}")

    actual_value = publication[field_name]
    return OPERATORS[operator](actual_value, expected_value)


def match_subscription(publication, subscription):
    """Return True when all subscription conditions match the publication."""
    return all(match_condition(publication, condition) for condition in subscription)
