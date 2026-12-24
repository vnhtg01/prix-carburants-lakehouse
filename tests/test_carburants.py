import xml.etree.ElementTree as ET

import pytest

import sample
from carburants import config, consumer, producer, serving, transform


@pytest.fixture(scope="session")
def silver(tmp_path_factory):
    path = tmp_path_factory.mktemp("data") / "bronze.parquet"
    path.write_bytes(sample.parquet_bytes())
    spark = transform.get_spark()
    yield transform.to_silver(spark.read.parquet(str(path))).cache()
    spark.stop()


def test_silver_quality_rules(silver):
    rows = {r["station_id"]: r for r in silver.collect()}
    assert rows[1001]["gazole_prix_clean"] is None
    assert rows[1002]["gazole_is_stale"] and not rows[1002]["e10_is_stale"]
    assert rows[1000]["lat"] == pytest.approx(48.86, abs=0.05)


def test_gold_excludes_invalid_and_stale(silver):
    by_road = {r["road_type"]: r for r in transform.gold_by_road_type(silver).collect()}
    assert by_road["A"]["stations"] == 6
    assert by_road["R"]["stations"] == 22  # 24 moins un prix aberrant et un prix périmé
    assert transform.gold_by_department(silver).count() == 6


def test_document(silver):
    docs = {r["station_id"]: serving.to_document(r.asDict()) for r in silver.collect()}
    assert docs[1003] is None
    assert docs[1000]["location"]["coordinates"][0] == pytest.approx(2.35, abs=0.05)
    assert docs[1000]["services"] == ["Laverie", "Boutique alimentaire"]


@pytest.mark.parametrize("value,expected", [
    (None, []), (float("nan"), []), ("", []), ("a, b", ["a", "b"]),
    ('["a", "b"]', ["a", "b"]), (["a", None], ["a"]),
])
def test_clean_list(value, expected):
    assert serving.clean_list(value) == expected


def test_parse_station():
    pdv = ET.fromstring('<pdv id="7" cp="75001"><prix nom="Gazole" valeur="1.8"/><rupture nom="E10"/></pdv>')
    assert producer.parse_station(pdv) == {
        "station_id": 7, "cp": "75001", "prices": {"gazole": 1.8}, "ruptures": ["E10"]}


def test_consumer_uses_department_from_mongodb():
    class Col:
        def find_one_and_update(self, *_args, **_kwargs):
            return {"dept_code": "2A"}

    class Cache:
        deleted = ()

        def scan_iter(self, pattern):
            return [pattern.replace("*", "gazole:5")]

        def delete(self, *keys):
            self.deleted = keys
            return len(keys)

    cache = Cache()
    assert consumer.apply_event({"station_id": 1, "cp": "20000", "prices": {}}, Col(), cache)
    assert cache.deleted == ("cheapest:2A:gazole:5",)


def test_missing_secret_is_explicit(monkeypatch):
    monkeypatch.delenv("MONGO_URI", raising=False)
    with pytest.raises(RuntimeError, match="MONGO_URI"):
        config.mongo_uri()
