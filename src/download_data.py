
# -*- coding: utf-8 -*-
"""
Étape 1 : Téléchargement officiel CDC BRFSS 2023
et conversion SAS Transport (.XPT) vers Parquet brut par blocs.
"""

import argparse
import shutil
import zipfile
from pathlib import Path
from typing import Optional

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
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


def download_file(
    url: str,
    destination: Path,
    timeout: int = 60
) -> Path:
    """Télécharge un fichier HTTP(S) avec barre de progression."""

    destination.parent.mkdir(parents=True, exist_ok=True)

    headers = {
        "User-Agent": "HealthRiskAnalytics-EMSI/1.0 (Academic Big Data Project)"
    }

    print(f"[INFO] Téléchargement depuis : {url}")

    with requests.get(
        url,
        stream=True,
        timeout=timeout,
        headers=headers
    ) as response:

        response.raise_for_status()

        total_size = int(response.headers.get("content-length", 0))

        tmp_path = destination.with_suffix(
            destination.suffix + ".part"
        )

        try:
            with open(tmp_path, "wb") as f, tqdm(
                total=total_size,
                unit="o",
                unit_scale=True,
                unit_divisor=1024,
                desc=destination.name,
            ) as bar:

                for chunk in response.iter_content(
                    chunk_size=1024 * 1024
                ):
                    if chunk:
                        f.write(chunk)
                        bar.update(len(chunk))

            shutil.move(str(tmp_path), str(destination))

        except Exception:
            if tmp_path.exists():
                tmp_path.unlink()
            raise

    size_mb = destination.stat().st_size / (1024 * 1024)

    print(
        f"[OK] Fichier enregistré : "
        f"{destination} ({size_mb:.1f} Mo)"
    )

    return destination


def extract_xpt_from_zip(
    zip_path: Path,
    output_dir: Path = RAW_DIR
) -> Path:
    """Extrait le fichier XPT CDC en normalisant son nom."""

    if not zip_path.exists():
        raise FileNotFoundError(
            f"Archive introuvable : {zip_path}"
        )

    output_dir.mkdir(parents=True, exist_ok=True)

    with zipfile.ZipFile(zip_path, "r") as zf:

        members = zf.namelist()

        xpt_members = [
            member
            for member in members
            if Path(member).name.strip().lower().endswith(".xpt")
        ]

        if not xpt_members:
            raise ValueError(
                f"Aucun fichier .XPT trouvé dans {zip_path}. "
                f"Contenu : {members}"
            )

        target_member = xpt_members[0]
        extracted = output_dir / "LLCP2023.XPT"

        print(
            f"[INFO] Extraction de '{target_member}' "
            f"vers {extracted} ..."
        )

        with zf.open(target_member, "r") as source:
            with open(extracted, "wb") as destination:
                shutil.copyfileobj(
                    source,
                    destination,
                    length=1024 * 1024
                )

    size_mb = extracted.stat().st_size / (1024 * 1024)

    print(
        f"[OK] Fichier XPT prêt : "
        f"{extracted} ({size_mb:.1f} Mo)"
    )

    return extracted


def extract_codebook(
    zip_path: Path,
    output_dir: Path = RAW_DIR / "codebook"
) -> Optional[Path]:
    """Extrait le codebook HTML officiel CDC BRFSS 2023."""

    if not zip_path.exists():
        print(f"[WARN] Codebook introuvable : {zip_path}")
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
    Convertit LLCP2023.XPT en Parquet par blocs.
    Utilise Pandas pour lire le fichier SAS Transport.
    """

    if not xpt_path.exists():
        raise FileNotFoundError(
            f"Fichier XPT introuvable : {xpt_path}"
        )

    if chunksize <= 0:
        raise ValueError(
            "La taille des blocs doit être supérieure à zéro."
        )

    parquet_path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    if parquet_path.exists():
        parquet_path.unlink()

    print(
        f"[INFO] Conversion XPT -> Parquet "
        f"par blocs de {chunksize:,} lignes..."
    )

    writer = None
    total_rows = 0
    num_cols = 0

    try:
        reader = pd.read_sas(
            str(xpt_path),
            format="xport",
            encoding="latin1",
            chunksize=chunksize,
        )

        for chunk_idx, df in enumerate(reader, start=1):

            df.columns = [
                str(column).strip().upper()
                for column in df.columns
            ]

            table = pa.Table.from_pandas(
                df,
                preserve_index=False
            )

            if writer is None:

                schema_fields = []

                for field in table.schema:

                    if pa.types.is_null(field.type):
                        schema_fields.append(
                            pa.field(
                                field.name,
                                pa.float64()
                            )
                        )
                    else:
                        schema_fields.append(field)

                unified_schema = pa.schema(schema_fields)

                table = table.cast(
                    unified_schema,
                    safe=False
                )

                writer = pq.ParquetWriter(
                    str(parquet_path),
                    unified_schema,
                    compression="snappy",
                )

                num_cols = len(unified_schema)

            else:

                table = table.cast(
                    writer.schema,
                    safe=False
                )

            writer.write_table(table)

            total_rows += len(df)

            print(
                f"  - Bloc {chunk_idx}: "
                f"+{len(df):,} lignes "
                f"(total: {total_rows:,})"
            )

    finally:

        if writer is not None:
            writer.close()

    if total_rows == 0:
        raise ValueError(
            "Aucune ligne n'a été lue pendant la conversion."
        )

    xpt_mb = xpt_path.stat().st_size / (1024 * 1024)
    pq_mb = parquet_path.stat().st_size / (1024 * 1024)

    ratio = (
        (1 - pq_mb / xpt_mb) * 100
        if xpt_mb > 0
        else 0.0
    )

    print(
        f"\n[OK] Conversion terminée : "
        f"{total_rows:,} lignes x {num_cols} colonnes\n"
        f"     Taille XPT     : {xpt_mb:.1f} Mo\n"
        f"     Taille Parquet : {pq_mb:.1f} Mo "
        f"(gain: {ratio:.1f}%)"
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
        description=(
            "Téléchargement et conversion "
            "BRFSS 2023 (CDC) vers Parquet brut."
        )
    )

    parser.add_argument(
        "--skip-download",
        action="store_true",
        help=(
            "Ne pas télécharger. Utiliser un fichier "
            "LLCP2023.XPT ou ZIP déjà présent."
        ),
    )

    parser.add_argument(
        "--with-codebook",
        action="store_true",
        help=(
            "Télécharger également le codebook "
            "HTML officiel CDC 2023."
        ),
    )

    parser.add_argument(
        "--input-xpt",
        type=Path,
        default=None,
        help=(
            "Chemin personnalisé vers un fichier "
            "LLCP2023.XPT déjà téléchargé."
        ),
    )

    parser.add_argument(
        "--chunksize",
        type=int,
        default=50_000,
        help=(
            "Nombre de lignes par bloc "
            "lors de la conversion XPT -> Parquet."
        ),
    )

    args = parser.parse_args()

    ensure_directories()

    xpt_path = args.input_xpt or RAW_XPT_PATH

    if not args.skip_download and args.input_xpt is None:

        if not RAW_XPT_PATH.exists():

            if not RAW_ZIP_PATH.exists():

                try:
                    download_file(
                        CDC_BRFSS_2023_XPT_ZIP_URL,
                        RAW_ZIP_PATH
                    )

                except Exception as exc:
                    raise RuntimeError(
                        f"Échec du téléchargement automatique "
                        f"depuis CDC ({exc}).\n"
                        f"Téléchargez manuellement LLCP2023XPT.zip "
                        f"depuis :\n"
                        f"  {CDC_BRFSS_2023_PAGE}\n"
                        f"Puis placez-le dans : {RAW_ZIP_PATH}\n"
                        f"Et relancez avec : "
                        f"python -m src.download_data --skip-download"
                    ) from exc

            xpt_path = extract_xpt_from_zip(
                RAW_ZIP_PATH
            )

        if args.with_codebook:

            if not CODEBOOK_ZIP_PATH.exists():

                try:
                    download_file(
                        CDC_BRFSS_2023_CODEBOOK_ZIP_URL,
                        CODEBOOK_ZIP_PATH
                    )

                except Exception as exc:
                    print(
                        f"[WARN] Téléchargement du codebook "
                        f"ignoré : {exc}"
                    )

            if CODEBOOK_ZIP_PATH.exists():
                extract_codebook(CODEBOOK_ZIP_PATH)

    elif not xpt_path.exists() and RAW_ZIP_PATH.exists():

        xpt_path = extract_xpt_from_zip(
            RAW_ZIP_PATH
        )

    if not xpt_path.exists():
        raise FileNotFoundError(
            f"Impossible de trouver le fichier XPT : {xpt_path}"
        )

    convert_xpt_to_parquet(
        xpt_path=xpt_path,
        parquet_path=RAW_PARQUET_PATH,
        chunksize=args.chunksize
    )


if __name__ == "__main__":
    main()
