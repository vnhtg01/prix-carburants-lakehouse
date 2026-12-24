"""Exécuter toute la chaîne batch : python -m carburants.pipeline"""
from .bronze import extract_to_bronze
from .serving import load_silver
from .transform import bronze_to_gold


def main() -> None:
    count = load_silver(bronze_to_gold(extract_to_bronze()))
    print(f"[ok] {count} stations disponibles dans l'API")


if __name__ == "__main__":
    main()
