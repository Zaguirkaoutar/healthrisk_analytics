# -*- coding: utf-8 -*-
"""
Étape 1 (Kawtar) : Téléchargement officiel CDC BRFSS 2023 et conversion
optimisée SAS Transport (.XPT) -> Parquet brut (lecture par blocs pour
économiser la mémoire vive sur ~433 323 lignes x ~345-350 colonnes).

Source officielle : https://www.cdc.gov/brfss/annual_data/annual_2023.html
"""

import argparse
import shutil
import zipfile
from pathlib import Path
from typing import Optional

import pyarrow as pa
import pyarrow.parquet as pq
import pyreadstat
import requests
from tqdm import tqdm

from src.cleaning_config import (
    CDC_BRFSS_2023_CODEBOOK_ZIP_URL,
    CDC_BRFSS_2023_PAGE,
    CDC_BRFSS_2023_XPT_ZIP_URL,
    CODEBOOK_ZIP_PATH,
    RAW_DIR,
    RAW_PARQUET_PATH,
    RAW_XPT_PATH,
    RAW_ZIP_PATH,
    ensure_directories,
)


def download_file(url: str, destination: Path, timeout: int = 60) -> Path:
    """Télécharge un fichier HTTP(S) avec barre de progression."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    headers = {"User-Agent": "HealthRiskAnalytics-EMSI/1.0 (Academic Big Data Project)"}

    print(f"[INFO] Téléchargement depuis : {url}")
    with requests.get(url, stream=True, timeout=timeout, headers=headers) as response:
        response.raise_for_status()
        total_size = int(response.headers.get("content-length", 0))
        tmp_path = destination.with_suffix(destination.suffix + ".part")

        with open(tmp_path, "wb") as f, tqdm(
            total=total_size,
            unit="o",
            unit_scale=True,
            unit_divisor=1024,
            desc=destination.name,
        ) as bar:
            for chunk in response.iter_content(chunk_size=1024 * 1024):
                if chunk:
                    f.write(chunk)
                    bar.update(len(chunk))

        shutil.move(str(tmp_path), str(destination))

    size_mb = destination.stat().st_size / (1024 * 1024)
    print(f"[OK] Fichier enregistré : {destination} ({size_mb:.1f} Mo)")
    return destination


def extract_xpt_from_zip(zip_path: Path, output_dir: Path = RAW_DIR) -> Path:
    """Extrait le fichier .XPT contenu dans l'archive officielle CDC."""
    if not zip_path.exists():
        raise FileNotFoundError(f"Archive introuvable : {zip_path}")

    with zipfile.ZipFile(zip_path, "r") as zf:
        members = zf.namelist()
        xpt_members = [m for m in members if m.strip().lower().endswith(".xpt")]
        if not xpt_members:
            raise ValueError(f"Aucun fichier .XPT trouvé dans {zip_path} (contenu: {members})")

        target_member = xpt_members[0]
        print(f"[INFO] Extraction de '{target_member}' vers {output_dir} ...")
        zf.extract(target_member, output_dir)
        extracted = output_dir / target_member

    # Normalise le nom (certaines archives CDC ajoutent un espace final ex: 'LLCP2023.XPT ')
    if extracted.name.strip().upper() == "LLCP2023.XPT" and extracted != RAW_XPT_PATH:
        if RAW_XPT_PATH.exists():
            RAW_XPT_PATH.unlink()
        extracted.rename(RAW_XPT_PATH)
        extracted = RAW_XPT_PATH

    size_mb = extracted.stat().st_size / (1024 * 1024)
    print(f"[OK] Fichier XPT prêt : {extracted} ({size_mb:.1f} Mo)")
    return extracted


def extract_codebook(zip_path: Path, output_dir: Path = RAW_DIR / "codebook") -> Optional[Path]:
    """Extrait le codebook HTML officiel CDC BRFSS 2023."""
    if not zip_path.exists():
        return None
    output_dir.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(zip_path, "r") as zf:
        zf.extractall(output_dir)
    print(f"[OK] Codebook extrait dans : {output_dir}")
    return output_dir


def convert_xpt_to_parquet(
    xpt_path: Path = RAW_XPT_PATH,
    parquet_path: Path = RAW_PARQUET_PATH,
    chunksize: int = 50_000,
) -> dict:
    """
    Convertit LLCP2023.XPT en Parquet brut par blocs (streaming) afin d'éviter
    de saturer la RAM lors de la lecture avec PySpark.
    """
    if not xpt_path.exists():
        raise FileNotFoundError(f"Fichier XPT introuvable : {xpt_path}")

    parquet_path.parent.mkdir(parents=True, exist_ok=True)
    if parquet_path.exists():
        parquet_path.unlink()

    print(f"[INFO] Conversion XPT -> Parquet brut par blocs de {chunksize:,} lignes...")
    writer = None
    total_rows = 0
    num_cols = 0

    try:
        reader = pyreadstat.read_file_in_chunks(
            pyreadstat.read_xport,
            str(xpt_path),
            chunksize=chunksize,
            apply_value_formats=False,
        )
        for chunk_idx, (df, meta) in enumerate(reader, start=1):
            # Harmonise les noms de colonnes en majuscules sans espaces superflus
            df.columns = [c.strip().upper() for c in df.columns]
            # Convertit les colonnes float64/object de manière uniforme pour PyArrow
            table = pa.Table.from_pandas(df, preserve_index=False)

            if writer is None:
                # Utilise un schéma float64/string cohérent si nécessaire
                schema_fields = []
                for field in table.schema:
                    if pa.types.is_null(field.type):
                        schema_fields.append(pa.field(field.name, pa.float64()))
                    else:
                        schema_fields.append(field)
                unified_schema = pa.schema(schema_fields)
                table = table.cast(unified_schema, safe=False)
                writer = pq.ParquetWriter(
                    str(parquet_path),
                    unified_schema,
                    compression="snappy",
                )
                num_cols = len(unified_schema)
            else:
                # Aligne chaque bloc sur le schéma unifié (évite les conflits int/float/null)
                table = table.cast(writer.schema, safe=False)

            writer.write_table(table)
            total_rows += len(df)
            print(f"  - Bloc {chunk_idx}: +{len(df):,} lignes (total: {total_rows:,})")
    finally:
        if writer is not None:
            writer.close()

    xpt_mb = xpt_path.stat().st_size / (1024 * 1024)
    pq_mb = parquet_path.stat().st_size / (1024 * 1024)
    ratio = (1 - pq_mb / xpt_mb) * 100 if xpt_mb > 0 else 0.0

    print(
        f"[OK] Conversion terminée : {total_rows:,} lignes x {num_cols} colonnes\n"
        f"     Taille XPT     : {xpt_mb:.1f} Mo\n"
        f"     Taille Parquet : {pq_mb:.1f} Mo (gain: {ratio:.1f}%)"
    )
    return {
        "rows": total_rows,
        "columns": num_cols,
        "xpt_size_mb": round(xpt_mb, 2),
        "parquet_size_mb": round(pq_mb, 2),
        "compression_gain_pct": round(ratio, 2),
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Téléchargement et conversion BRFSS 2023 (CDC) vers Parquet brut."
    )
    parser.add_argument(
        "--skip-download",
        action="store_true",
        help="Ne pas télécharger (utiliser un fichier LLCP2023.XPT ou .zip déjà présent).",
    )
    parser.add_argument(
        "--with-codebook",
        action="store_true",
        help="Télécharger également le codebook HTML officiel CDC 2023.",
    )
    parser.add_argument(
        "--input-xpt",
        type=Path,
        default=None,
        help="Chemin personnalisé vers un fichier LLCP2023.XPT déjà téléchargé.",
    )
    parser.add_argument(
        "--chunksize",
        type=int,
        default=50_000,
        help="Nombre de lignes par bloc lors de la conversion XPT -> Parquet.",
    )
    args = parser.parse_args()
    ensure_directories()

    xpt_path = args.input_xpt or RAW_XPT_PATH

    if not args.skip_download and args.input_xpt is None:
        if not RAW_XPT_PATH.exists():
            if not RAW_ZIP_PATH.exists():
                try:
                    download_file(CDC_BRFSS_2023_XPT_ZIP_URL, RAW_ZIP_PATH)
                except Exception as exc:
                    raise RuntimeError(
                        f"Échec du téléchargement automatique depuis CDC ({exc}).\n"
                        f"Téléchargez manuellement LLCP2023XPT.zip depuis :\n"
                        f"  {CDC_BRFSS_2023_PAGE}\n"
                        f"puis placez-le dans : {RAW_ZIP_PATH}\n"
                        f"et relancez avec : python -m src.download_data --skip-download"
                    ) from exc
            xpt_path = extract_xpt_from_zip(RAW_ZIP_PATH)

        if args.with_codebook and not CODEBOOK_ZIP_PATH.exists():
            try:
                download_file(CDC_BRFSS_2023_CODEBOOK_ZIP_URL, CODEBOOK_ZIP_PATH)
                extract_codebook(CODEBOOK_ZIP_PATH)
            except Exception as exc:
                print(f"[WARN] Téléchargement du codebook ignoré : {exc}")
    elif not xpt_path.exists() and RAW_ZIP_PATH.exists():
        xpt_path = extract_xpt_from_zip(RAW_ZIP_PATH)

    convert_xpt_to_parquet(xpt_path=xpt_path, parquet_path=RAW_PARQUET_PATH, chunksize=args.chunksize)


if __name__ == "__main__":
    main()
