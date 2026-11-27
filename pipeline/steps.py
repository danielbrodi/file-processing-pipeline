"""Admission and execution of the supported ordered record operations."""

STRING_OPS = {"trim": str.strip, "uppercase": str.upper, "lowercase": str.lower}


def check_transform(params):
    if not params or params.keys() - {"filter", "operations", "select_columns"}:
        raise ValueError("transform requires filter, operations, or select_columns")
    if "filter" in params:
        rule = params["filter"]
        if (not isinstance(rule, dict) or rule.keys() != {"field", "equals"}
                or not isinstance(rule["field"], str) or isinstance(rule["equals"], (list, dict))):
            raise ValueError("filter requires a field and a scalar equals value")
    if "operations" in params:
        operations = params["operations"]
        if not isinstance(operations, list) or not operations:
            raise ValueError("operations must be a nonempty list")
        for operation in operations:
            if (not isinstance(operation, dict) or operation.keys() != {"field", "op"}
                    or not isinstance(operation["field"], str) or not isinstance(operation["op"], str)
                    or operation["op"] not in STRING_OPS):
                raise ValueError("operations require a field and trim, uppercase, or lowercase")
    if "select_columns" in params:
        fields = params["select_columns"]
        if (not isinstance(fields, list) or not fields or not all(isinstance(f, str) for f in fields)
                or len(fields) != len(set(fields))):
            raise ValueError("select_columns requires an ordered list of distinct field names")


def checked_steps(definition, input_format, endpoints):
    if not isinstance(definition, dict) or definition.keys() != {"pipeline"}:
        raise ValueError("Expected a pipeline field")
    steps = definition["pipeline"]
    if not isinstance(steps, list) or not 1 <= len(steps) <= 6:
        raise ValueError("Expected file steps and an optional final notify step")
    names = []
    for position, step in enumerate(steps):
        if not isinstance(step, dict) or step.keys() != {"step", "params"} or not isinstance(step["params"], dict):
            raise ValueError("Each step requires a name and params")
        name, params = step["step"], step["params"]
        if name == "notify":
            if position != len(steps) - 1 or not names:
                raise ValueError("notify must follow the file steps")
            if names == ["validate"]:
                raise ValueError("notify cannot directly follow standalone validation")
            if (params.keys() != {"webhook_url"} or not isinstance(params["webhook_url"], str)
                    or params["webhook_url"] not in endpoints):
                raise ValueError("notify requires an approved webhook endpoint")
            break
        if input_format == "zip":
            if name != "decompress" or params not in (
                {"algorithm": "zip", "output_format": "csv"}, {"algorithm": "zip", "output_format": "json"}
            ):
                raise ValueError("ZIP requires a leading decompress step with algorithm zip and output_format csv or json")
            input_format = params["output_format"]
        elif name == "validate":
            if params != {"expected_type": input_format}:
                raise ValueError(f"validate requires expected_type {input_format}")
        elif name == "transform":
            check_transform(params)
        elif name == "convert":
            destination = "json" if input_format == "csv" else "csv"
            if params != {"output_format": destination}:
                raise ValueError(f"convert requires output_format {destination}")
            input_format = destination
        elif name == "compress":
            if params != {"algorithm": "gzip"}:
                raise ValueError("compress requires algorithm gzip")
        else:
            raise ValueError(f"Unsupported step or params for {input_format} input")
        names.append(name)
    ordered = [name for name in ("decompress", "validate", "transform", "convert", "compress") if name in names]
    if names != ordered:
        raise ValueError("Expected steps in order: decompress, validate, transform, convert, compress")
    return steps


def field_value(record, field, operation, location):
    if field not in record:
        raise ValueError(f"{location}: {operation} missing field {field!r}")
    return record[field]


def transform_header(header, params):
    """CSV provides a schema even when there are no rows."""
    fields = set(header)
    requested = []
    if "filter" in params:
        requested.append(("filter", params["filter"]["field"]))
    requested.extend((op["op"], op["field"]) for op in params.get("operations", ()))
    requested.extend(("select_columns", field) for field in params.get("select_columns", ()))
    for operation, field in requested:
        if field not in fields:
            raise ValueError(f"CSV header: {operation} missing field {field!r}")
    return params.get("select_columns", header)


def transform_records(records, params):
    rule = params.get("filter")
    for number, record in enumerate(records, 1):
        location = f"Record {number}"
        if rule is not None:
            value = field_value(record, rule["field"], "filter", location)
            target = rule["equals"]
            if isinstance(value, bool) != isinstance(target, bool) or value != target:
                continue
        for operation in params.get("operations", ()):
            field, op = operation["field"], operation["op"]
            value = field_value(record, field, op, location)
            if not isinstance(value, str):
                raise ValueError(f"{location}: {op} requires a string in field {field!r}")
            record[field] = STRING_OPS[op](value)
        if "select_columns" in params:
            record = {f: field_value(record, f, "select_columns", location) for f in params["select_columns"]}
        yield record
