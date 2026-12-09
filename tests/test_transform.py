"""Unit tests for fhir_lib.transform: pure FHIR R4 JSON -> row mapping (no I/O)."""
from datetime import date, datetime, timedelta, timezone

import pytest
from fhir_lib.transform import observation_row, parse_full_date, parse_instant, patient_row

# ---------------------------------------------------------------- parse_instant


def test_parse_instant_utc_z_suffix():
    assert parse_instant("2024-01-02T10:00:00Z") == datetime(2024, 1, 2, 10, tzinfo=timezone.utc)


def test_parse_instant_keeps_offset():
    dt = parse_instant("2024-01-02T10:00:00+01:00")
    assert dt.utcoffset() == timedelta(hours=1)


@pytest.mark.parametrize(
    "value",
    [
        None,
        "",
        "2024-01-02",  # date only, no time
        "2024-01-02T10:00:00",  # time without offset (invalid in FHIR)
        "2024-13-02T10:00:00Z",  # invalid month
        "not-a-date-at-all!!",
    ],
)
def test_parse_instant_returns_none_for_partial_or_invalid(value):
    assert parse_instant(value) is None


# ------------------------------------------------------------- parse_full_date


def test_parse_full_date_complete():
    assert parse_full_date("1980-05-17") == date(1980, 5, 17)


@pytest.mark.parametrize("value", [None, "", "1980", "1980-05", "1980-02-30"])
def test_parse_full_date_returns_none_for_partial_or_invalid(value):
    assert parse_full_date(value) is None


# ----------------------------------------------------------------- patient_row


def test_patient_row_full_mapping():
    res = {
        "id": "p1",
        "name": [
            {"use": "nickname", "family": "Smith", "given": ["Jo"]},
            {"use": "official", "family": "Smith", "given": ["Joanna", None, "Marie"]},
        ],
        "gender": "female",
        "birthDate": "1980-05-17",
        "active": True,
        "meta": {"versionId": "3", "lastUpdated": "2024-01-02T10:00:00Z"},
    }
    assert patient_row(res) == {
        "patient_id": "p1",
        "family_name": "Smith",
        "given_names": "Joanna Marie",  # official name preferred; non-strings dropped
        "gender": "female",
        "birth_date_raw": "1980-05-17",
        "birth_date": date(1980, 5, 17),
        "active": True,
        "version_id": "3",
        "last_updated": datetime(2024, 1, 2, 10, tzinfo=timezone.utc),
    }


def test_patient_row_falls_back_to_first_name_when_no_official():
    res = {"id": "p2", "name": [{"family": "Pérez", "given": ["Ana"]}, {"family": "Other"}]}
    row = patient_row(res)
    assert row["family_name"] == "Pérez"
    assert row["given_names"] == "Ana"


def test_patient_row_partial_birth_date_keeps_raw_value():
    row = patient_row({"id": "p3", "birthDate": "1980"})
    assert row["birth_date_raw"] == "1980"
    assert row["birth_date"] is None


def test_patient_row_minimal_resource():
    row = patient_row({"id": "p4"})
    assert row["patient_id"] == "p4"
    assert row["family_name"] is None
    assert row["given_names"] is None
    assert row["last_updated"] is None


def test_patient_row_requires_id():
    with pytest.raises(KeyError):
        patient_row({"gender": "male"})


# ------------------------------------------------------------- observation_row


def test_observation_row_full_numeric_mapping():
    res = {
        "id": "o1",
        "subject": {"reference": "Patient/p1"},
        "status": "final",
        "category": [{"coding": [{"code": "vital-signs"}]}],
        "code": {"coding": [{"system": "http://loinc.org", "code": "8867-4", "display": "Heart rate"}]},
        "effectiveDateTime": "2024-01-02T10:00:00+00:00",
        "valueQuantity": {"value": 72, "unit": "beats/minute", "code": "/min"},
        "meta": {"versionId": "1", "lastUpdated": "2024-01-03T00:00:00Z"},
    }
    row = observation_row(res)
    assert row["observation_id"] == "o1"
    assert row["patient_ref"] == "Patient/p1"
    assert row["patient_id"] == "p1"
    assert row["status"] == "final"
    assert row["category_code"] == "vital-signs"
    assert (row["code_system"], row["code"], row["code_display"]) == ("http://loinc.org", "8867-4", "Heart rate")
    assert row["effective_at"] == datetime(2024, 1, 2, 10, tzinfo=timezone.utc)
    assert (row["value_numeric"], row["value_unit"], row["value_ucum_code"]) == (72, "beats/minute", "/min")
    assert row["value_text"] is None
    assert row["version_id"] == "1"


@pytest.mark.parametrize(
    ("reference", "expected_id"),
    [
        ("Patient/123", "123"),
        ("https://hapi.fhir.org/baseR4/Patient/123", "123"),
        ("Group/g1", None),
        (None, None),
    ],
)
def test_observation_row_extracts_patient_id(reference, expected_id):
    res = {"id": "o", "subject": {"reference": reference}} if reference else {"id": "o"}
    assert observation_row(res)["patient_id"] == expected_id


@pytest.mark.parametrize(
    "effective",
    [
        {"effectiveDateTime": "2024-01-02T10:00:00Z"},
        {"effectiveInstant": "2024-01-02T10:00:00Z"},
        {"effectivePeriod": {"start": "2024-01-02T10:00:00Z"}},
    ],
)
def test_observation_row_effective_fallbacks(effective):
    row = observation_row({"id": "o", **effective})
    assert row["effective_at"] == datetime(2024, 1, 2, 10, tzinfo=timezone.utc)


@pytest.mark.parametrize(
    ("value_field", "expected"),
    [
        ({"valueQuantity": {"value": 36.6}}, 36.6),
        ({"valueQuantity": {"value": 0}}, 0),
        ({"valueInteger": 5}, 5),
        ({"valueInteger": 0}, 0),  # zero is a valid measurement and must not be lost
        ({"valueDecimal": 1.5}, 1.5),
        ({"valueInteger": True}, None),  # bool is an int subclass in Python; not a number in FHIR
    ],
)
def test_observation_row_numeric_values(value_field, expected):
    assert observation_row({"id": "o", **value_field})["value_numeric"] == expected


def test_observation_row_value_string():
    assert observation_row({"id": "o", "valueString": "positive"})["value_text"] == "positive"


def test_observation_row_codeable_concept_text_then_display():
    with_text = {"id": "o", "valueCodeableConcept": {"text": "Never smoker"}}
    only_coding = {"id": "o", "valueCodeableConcept": {"coding": [{"display": "Former smoker"}]}}
    assert observation_row(with_text)["value_text"] == "Never smoker"
    assert observation_row(only_coding)["value_text"] == "Former smoker"


def test_observation_row_code_display_falls_back_to_text():
    row = observation_row({"id": "o", "code": {"text": "Smoking status"}})
    assert row["code"] is None
    assert row["code_display"] == "Smoking status"


def test_observation_row_without_category():
    assert observation_row({"id": "o"})["category_code"] is None


def test_observation_row_keeps_components():
    components = [{"code": {"text": "systolic"}, "valueQuantity": {"value": 120}}]
    assert observation_row({"id": "o", "component": components})["components"] == components
