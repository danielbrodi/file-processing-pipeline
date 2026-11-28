import csv
import io
from decimal import Decimal
from pathlib import Path

import pytest
import simplejson

from tests.test_jobs import peak_mib, stored_steps


def transform(**params):
    return {"step": "transform", "params": params}


def convert_to(fmt):
    return {"step": "convert", "params": {"output_format": fmt}}


def validate_as(fmt):
    return {"step": "validate", "params": {"expected_type": fmt}}


def post(service, data, fmt, steps):
    media = {"csv": "text/csv", "json": "application/json", "zip": "application/zip"}[fmt]
    return service.client.post("/jobs", files={
        "file": (f"products.{fmt}", data, media),
        "pipeline": (None, simplejson.dumps({"pipeline": steps}, use_decimal=True)),
    })


def submit(service, data, fmt, steps):
    response = post(service, data, fmt, steps)
    assert response.status_code == 202, response.text
    return response.json()["status_url"]


def download(service, url, fmt):
    done = service.wait_state(url, "COMPLETED")
    result = service.client.get(done["result_url"]).raise_for_status()
    assert result.headers["Content-Disposition"] == f'attachment; filename="{done["id"]}.{fmt}"'
    media = {"csv": "text/csv", "json": "application/json", "csv.gz": "application/gzip", "json.gz": "application/gzip"}
    assert result.headers["Content-Type"].split(";")[0] == media[fmt]
    return result


def csv_rows(response):
    return list(csv.reader(io.StringIO(response.text, newline="")))


PRODUCTS = b'[{"sku":"0017","label":" green ","category":"tea"},{"sku":"0042","label":42,"category":"coffee"}]'
TEA = transform(filter={"field": "category", "equals": "tea"},
                operations=[{"field": "label", "op": "trim"}, {"field": "label", "op": "uppercase"}],
                select_columns=["sku", "label"])


def test_readme_products_upload(service):
    examples = Path(__file__).resolve().parents[1] / "examples"
    response = service.client.post("/jobs", files={
        "file": ("products.json", (examples / "products.json").read_bytes(), "application/json"),
        "pipeline": (None, (examples / "transform-to-csv.json").read_bytes()),
    })
    assert response.status_code == 202, response.text
    service.worker()
    assert csv_rows(download(service, response.json()["status_url"], "csv")) == [["sku", "label"], ["0017", "GREEN"]]


def test_json_transform_to_csv_recovers_committed_intermediate(service):
    url = submit(service, PRODUCTS, "json", [TEA, convert_to("csv")])
    worker = service.worker("after-claim")
    service.wait_stopped(worker)
    job_id = url.rsplit("/", 1)[1]
    original, conversion = stored_steps(service.data, job_id)
    assert (original["state"], original["input_format"], original["output_format"]) == ("COMPLETED", "json", "json")
    assert original["output_file"] == conversion["input_file"] == f"{job_id}.step-0.attempt-1.json"
    assert conversion["input_format"] == "json"
    assert simplejson.loads((service.data / original["output_file"]).read_bytes()) == [{"sku": "0017", "label": "GREEN"}]
    assert service.client.get(url).json()["current_step_index"] == 1
    assert service.client.get(url + "/result").status_code == 409
    worker.kill()
    worker.wait(timeout=10)
    service.worker()
    assert csv_rows(download(service, url, "csv")) == [["sku", "label"], ["0017", "GREEN"]]
    completed, retry = stored_steps(service.data, job_id)
    assert completed == original
    assert (retry["attempts"], retry["input_file"], retry["input_format"]) == (2, original["output_file"], "json")
    assert (retry["output_file"], retry["output_format"]) == (f"{job_id}.step-1.attempt-2.csv", "csv")


def test_csv_transform_quoted_multiline_and_chain(service):
    data = b'category,sku,label\r\ntea,0017," GrEeN,\nTea "\r\ncoffee,0042,skip\r\n'
    step = transform(filter={"field": "category", "equals": "tea"},
                     operations=[{"field": "label", "op": op} for op in ("uppercase", "trim", "lowercase")],
                     select_columns=["label", "sku"])
    service.worker()
    url = submit(service, data, "csv", [step])
    assert csv_rows(download(service, url, "csv")) == [["label", "sku"], ["green,\ntea", "0017"]]
    url = submit(service, data, "csv", [validate_as("csv"), step, convert_to("json")])
    assert download(service, url, "json").json() == [{"label": "green,\ntea", "sku": "0017"}]


@pytest.mark.parametrize("fmt,bad_header,bad_record", [
    ("csv", b"sku,sku\n", b"sku,label\n0017,tea\n0042\n"),
    ("json", b'{"sku":"0017"}', b'[{"sku":"0017"},{"sku":'),
])
def test_standalone_validation_rejects_invalid_input(service, fmt, bad_header, bad_record):
    steps = [validate_as(fmt)]
    assert post(service, bad_header, fmt, steps).status_code == 415
    url = submit(service, bad_record, fmt, steps)
    service.worker()
    failed = service.wait_state(url, "FAILED")
    step, = failed["steps"]
    assert step["step"] == "validate" and step["state"] == "FAILED"
    assert failed["error"] and failed["error"] == step["error"]
    assert failed["result_url"] is None
    assert service.client.get(url + "/result").status_code == 409


def test_json_to_csv_header_round_trip(service):
    rows = [{" sku ": "0017", "label,short": "green"}, {"label,short": "black", " sku ": "0042"}]
    service.worker()
    url = submit(service, simplejson.dumps(rows).encode(), "json", [convert_to("csv")])
    result = download(service, url, "csv")
    assert csv_rows(result) == [[" sku ", "label,short"], ["0017", "green"], ["0042", "black"]]
    url = submit(service, result.content, "csv", [convert_to("json")])
    assert download(service, url, "json").json() == rows


def test_json_transform_preserves_blank_key(service):
    service.worker()
    step = transform(operations=[{"field": "label", "op": "trim"}])
    url = submit(service, b'[{" ":"kept","label":" tea "}]', "json", [step])
    assert download(service, url, "json").json() == [{" ": "kept", "label": "tea"}]


def test_json_scalars_headers_and_number_precision(service):
    exact = Decimal("1234567890.12345678901234567890123456789")
    large = 10**80 + 1
    row = {"sku": "0017", "price": exact, "count": large, "available": True, "missing": None, "label": 'A,"B"\nC'}
    second = dict(reversed(list({**row, "available": False}.items())))
    data = simplejson.dumps([row, second], use_decimal=True).encode()
    service.worker()
    url = submit(service, data, "json", [validate_as("json"), convert_to("csv")])
    cells = ["0017", str(exact), str(large), "true", "", 'A,"B"\nC']
    assert csv_rows(download(service, url, "csv")) == [list(row), cells, cells[:3] + ["false"] + cells[4:]]
    step = transform(filter={"field": "price", "equals": exact},
                     operations=[{"field": "label", "op": "lowercase"}])
    url = submit(service, data, "json", [step])
    result = simplejson.loads(download(service, url, "json").content, use_decimal=True)
    assert result == [{**record, "label": 'a,"b"\nc'} for record in (row, second)]
    status = simplejson.loads(service.client.get(url).content, use_decimal=True)
    assert status["step"]["params"]["filter"]["equals"] == exact
    assert isinstance(status["step"]["params"]["filter"]["equals"], Decimal)
    stored, = stored_steps(service.data, status["id"])
    assert simplejson.loads(stored["definition"], use_decimal=True)["params"] == step["params"]


def test_filter_types_and_empty_outputs(service):
    service.worker()
    step = transform(filter={"field": "n", "equals": 1})
    url = submit(service, b'[{"n":true},{"n":"1"},{"n":1.0}]', "json", [step])
    assert download(service, url, "json").content == b'[{"n":1.0}]\n'
    for data, steps in [(b"[]", [convert_to("csv")]), (b'[{"n":2}]', [step, convert_to("csv")])]:
        assert download(service, submit(service, data, "json", steps), "csv").content == b""
    assert download(service, submit(service, b"[]", "json", [step]), "json").json() == []
    assert csv_rows(download(service, submit(service, b"n\n2\n", "csv", [step]), "csv")) == [["n"]]
    url = submit(service, b"other\n", "csv", [step, convert_to("json")])
    status = service.wait_state(url, "FAILED")
    assert "filter missing field 'n'" in status["steps"][0]["error"]
    assert status["steps"][1]["state"] == "SKIPPED"


@pytest.mark.parametrize("data,step,reason", [
    (b'[{"a":1}]', transform(operations=[{"field": "a", "op": "trim"}]), ("trim", "'a'")),
    (b'[{"a":1}]', transform(filter={"field": "b", "equals": 1}), ("filter", "'b'")),
    (b'[{"a":1}]', transform(operations=[{"field": "b", "op": "lowercase"}]), ("lowercase", "'b'")),
    (b'[{"a":1}]', transform(select_columns=["b"]), ("select_columns", "'b'")),
    (b'[{"a":{"inner":1}}]', transform(select_columns=["a"]), ("nested", "'a'")),
    (b'[{"a":[1]}]', validate_as("json"), ("nested", "'a'")),
    (b'[42]', validate_as("json"), ("Record 1", "flat")),
    (b'[{"a":1},{"a":', validate_as("json"), ()),
    (b'[{"a":1}] trailing', validate_as("json"), ()),
    (b'[{}]', convert_to("csv"), ("CSV", "header")),
    (b'[{"":1}]', convert_to("csv"), ("CSV", "header")),
    (b'[{"   ":1}]', convert_to("csv"), ("CSV", "header")),
    (br'[{"valid":1,"bad\nkey":2}]', convert_to("csv"), ("CSV", "header")),
    (b'[{"a":1},{"b":2}]', convert_to("csv"), ("convert", "'a'", "'b'")),
])
def test_json_failed_step_has_no_download(service, data, step, reason):
    steps = [step] if step["step"] == "convert" else [step, convert_to("csv")]
    url = submit(service, data, "json", steps)
    service.worker()
    status = service.wait_state(url, "FAILED")
    failed = status["steps"][0]
    assert failed["state"] == "FAILED" and failed["error"]
    assert all(part in failed["error"] for part in reason)
    assert all(s["state"] == "SKIPPED" and s["attempts"] == 0 for s in status["steps"][1:])
    assert status["result_url"] is None and service.client.get(url + "/result").status_code == 409
    assert not list(service.data.glob("*.attempt-*"))


def test_bad_admission_and_transform_params(service):
    assert post(service, b'{"a":1}', "json", [convert_to("csv")]).status_code == 415
    for steps in ([convert_to("json")], [convert_to("csv"), TEA], [transform(operations=[{"field": "a", "op": []}])],
                  [transform(select_columns=["a", "a"])], [transform(filter={"field": "x", "equals": {}})]):
        assert post(service, PRODUCTS, "json", steps).status_code == 422
    assert not list(service.data.glob("*.json"))


def test_json_text_and_number_cross_parser_chunks(service):
    # Split a UTF-8 codepoint and a decimal literal at different 64 KiB read boundaries.
    prefix = b'[{"a":"'
    text = b"x" * (65535 - len(prefix)) + "é".encode()
    middle = b'","n":'
    padding = b" " * (131070 - len(prefix + text + middle))
    number = b"12345678901234567890.01234567890123456789"
    data = prefix + text + middle + padding + number + b"}]"
    service.worker()
    url = submit(service, data, "json", [convert_to("csv")])
    assert csv_rows(download(service, url, "csv")) == [["a", "n"], [text.decode(), number.decode()]]


def test_large_json_memory(service, tmp_path):
    idle_peak = peak_mib(service.api.pid)
    path = tmp_path / "large.input"
    record = b'{"label":"' + b"x" * 986 + b'"}'
    count = 100000
    with path.open("wb") as file:
        file.write(b"[" + record)
        for _ in range(count - 1):
            file.write(b"," + record)
        file.write(b"]")
    with path.open("rb") as file:
        url = submit(service, file, "json", [convert_to("csv")])
    worker = service.worker()
    status = service.wait_state(url, "COMPLETED")
    with service.client.stream("GET", status["result_url"]) as response:
        response.raise_for_status()
        assert sum(chunk.count(b"\n") for chunk in response.iter_bytes()) == count + 1
    print(f"{path.stat().st_size} JSON bytes, {count} records: "
          f"API {peak_mib(service.api.pid):.1f} MiB, supervisor {peak_mib(worker.pid):.1f} MiB, "
          f"file child {service.file_peak_mib(status['id']):.1f} MiB (API pre-upload peak {idle_peak:.1f} MiB) peak RSS")
