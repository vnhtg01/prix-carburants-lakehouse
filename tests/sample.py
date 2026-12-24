"""Petit jeu de données SYNTHÉTIQUE au format de la source officielle."""
import io
import random
import zipfile
from datetime import datetime, timedelta, timezone

import pyarrow as pa
import pyarrow.parquet as pq

FUELS = ("gazole", "e10", "sp95", "sp98", "e85", "gplc")
DEPTS = [("75", "Paris", "11", "Île-de-France", 48.8566, 2.3522, "75011"),
         ("69", "Rhône", "84", "Auvergne-Rhône-Alpes", 45.7640, 4.8357, "69003"),
         ("2A", "Corse-du-Sud", "94", "Corse", 41.9192, 8.7386, "20000")]


def rows(per_dept: int = 10) -> list[dict]:
    rng, now, out = random.Random(0), datetime.now(timezone.utc), []
    for d, (code, dept, rcode, region, lat, lon, cp) in enumerate(DEPTS):
        for i in range(per_dept):
            row = {
                "id": (d + 1) * 1000 + i, "adresse": f"{i + 1} rue de l'Exemple", "cp": cp,
                "ville": dept, "pop": "A" if i % 5 == 0 else "R", "code_departement": code,
                "departement": dept, "code_region": rcode, "region": region,
                "horaires_automate_24_24": "Oui",
                "latitude": str((lat + rng.uniform(-0.02, 0.02)) * 100000),
                "longitude": str((lon + rng.uniform(-0.02, 0.02)) * 100000),
                "carburants_disponibles": "Gazole,E10", "carburants_rupture_temporaire": None,
                "services_service": "Laverie,Boutique alimentaire",
            }
            for fuel in FUELS:
                row[f"{fuel}_prix"] = round(rng.uniform(1.6, 2.2), 3)
                row[f"{fuel}_maj"] = now - timedelta(days=1)
            out.append(row)
    out[1]["gazole_prix"] = 0.001                      # prix aberrant
    out[2]["gazole_maj"] = now - timedelta(days=30)    # prix périmé
    out[3]["latitude"] = None                          # station sans coordonnées
    return out


def parquet_bytes() -> bytes:
    buf = io.BytesIO()
    pq.write_table(pa.Table.from_pylist(rows()), buf, coerce_timestamps="us")
    return buf.getvalue()


def xml_zip_bytes() -> bytes:
    xml = ('<pdv_liste><pdv id="1000" cp="75011" latitude="1" longitude="1">'
           '<prix nom="Gazole" valeur="1.111"/><rupture nom="E10"/></pdv>'
           '<pdv id="3000" cp="20000"><prix nom="Gazole" valeur="1.222"/></pdv>'
           '<pdv id="999999" cp="01000"/></pdv_liste>')
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("flux.xml", xml)
    return buf.getvalue()
