######################################################################
#                                                                    #
#  Project Name  : Batch 16 Python Task 6                            #
#  File Name     : standardize_vendors.py                            #
#  Author        : Dibya Dyuti Bhalla                                #
#  Created Date  : 21-12-2026                                       #
#  Modified By   : Dibya Dyuti Bhalla                                #
#  Modified Date : 21-12-2026                                       #
#  Version       : 1.0                                               #
#  Language      : Python 3.10+                                      #
#  Database      : PostgreSQL                                        #
#                                                                    #
#  Description   : Normalizes vendor names, performs exact and       #
#                  fuzzy matching, loads high-confidence matches     #
#                  and exports uncertain records for manual review.  #
#                                                                    #
######################################################################

# Pseudocode:
# 1. Load configuration and initialize dual-stream logging.
# 2. Connect to PostgreSQL and initialize the destination schema.
# 3. Read and validate the master vendor and invoice datasets.
# 4. Normalize master and invoice vendor names with regular expressions.
# 5. Apply exact matching, then fuzzy matching for unresolved names.
# 6. Route matches by the configured confidence threshold.
# 7. Export low-confidence records for manual review.
# 8. Transactionally replace the standardized invoice staging data.
# 9. Verify results, log summary metrics and release resources.

import configparser
import logging
import re
import sys

from datetime import datetime
from pathlib import Path

import pandas as pd
from rapidfuzz import fuzz, process
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL


base_dir = Path(__file__).resolve().parent.parent
script_name = Path(__file__).name
default_log_file = "logs/fuzzy_matching.log"


AUTO_MATCH_COLUMNS = [
    "invoice_id",
    "raw_vendor_name",
    "matched_vendor_id",
    "matched_vendor_name",
    "similarity_score",
    "match_method",
    "invoice_amount_usd",
    "invoice_date",
]


MANUAL_REVIEW_COLUMNS = [
    "invoice_id",
    "raw_vendor_name",
    "candidate_vendor_id",
    "candidate_vendor_name",
    "similarity_score",
    "match_method",
    "invoice_amount_usd",
    "invoice_date",
]


# Part A: Configuration, Logging & Schema Initialization
def resolve_path(path_value):
    """Convert a relative configuration path into a project path."""

    path = Path(path_value)

    if path.is_absolute():
        return path

    return base_dir / path


# Part A: Configuration, Logging & Schema Initialization
def load_config():
    """Read and validate settings.ini."""

    config_path = (
        base_dir
        / "config"
        / "settings.ini"
    )

    if not config_path.exists():
        raise FileNotFoundError(
            f"Configuration file not found: {config_path}"
        )

    config = configparser.ConfigParser(
        interpolation=None
    )

    loaded_files = config.read(
        config_path,
        encoding="utf-8",
    )

    if not loaded_files:
        raise RuntimeError(
            "Unable to read settings.ini."
        )

    required_sections = [
        "database",
        "paths",
        "matching",
    ]

    for section in required_sections:
        if section not in config:
            raise KeyError(
                f"Missing configuration section: {section}"
            )

    return config


# Part A: Configuration, Logging & Schema Initialization
def get_log_file():
    """Read the configured log path, falling back during startup errors."""

    config_path = base_dir / "config" / "settings.ini"
    config = configparser.ConfigParser(
        interpolation=None
    )

    try:
        config.read(
            config_path,
            encoding="utf-8",
        )

        return config.get(
            "paths",
            "log_file",
            fallback=default_log_file,
        )
    except (configparser.Error, OSError):
        return default_log_file


# Part A: Configuration, Logging & Schema Initialization
def setup_logging():
    """Configure identical terminal and append-only file logging."""

    log_path = resolve_path(get_log_file())

    log_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    logging.basicConfig(
        level=logging.INFO,
        format="%(message)s",
        handlers=[
            logging.StreamHandler(sys.stdout),
            logging.FileHandler(
                log_path,
                mode="a",
                encoding="utf-8",
            ),
        ],
        force=True,
    )


# Part A: Configuration, Logging & Schema Initialization
def current_timestamp():
    """Return a timestamp in the required logging format."""

    return datetime.now().strftime(
        "%d/%m/%Y %H:%M:%S"
    )


# Part A: Configuration, Logging & Schema Initialization
def run_step(step_number, description, operation, *args):
    """Run one major operation with start and success messages."""

    logging.info(
        "step_%s: %s started.",
        step_number,
        description,
    )

    result = operation(*args)

    logging.info(
        "step_%s completed successfully.",
        step_number,
    )

    return result


# Part A: Configuration, Logging & Schema Initialization
def create_database_engine(config):
    """Create and test the PostgreSQL connection."""

    database = config["database"]

    database_url = URL.create(
        drivername="postgresql+psycopg2",
        username=database["user"],
        password=database["password"],
        host=database["host"],
        port=database.getint("port"),
        database=database["dbname"],
    )

    engine = create_engine(
        database_url,
        pool_pre_ping=True,
    )

    with engine.connect() as connection:
        connection.execute(text("select 1"))

    logging.info(
        "PostgreSQL connection established."
    )

    return engine


# Part A: Configuration, Logging & Schema Initialization
def initialize_database(engine, sql_file):
    """Execute the table-creation SQL script."""

    sql_path = resolve_path(sql_file)

    if not sql_path.exists():
        raise FileNotFoundError(
            f"SQL file not found: {sql_path}"
        )

    sql_script = sql_path.read_text(
        encoding="utf-8"
    )

    with engine.begin() as connection:
        connection.exec_driver_sql(
            sql_script
        )

    logging.info(
        "Vendor matching table initialized."
    )


# Part B: Regex Normalization Architecture
def normalize_vendor_name(text_value):
    """Remove non-semantic differences from a vendor name."""

    if pd.isna(text_value):
        return ""

    normalized = str(
        text_value
    ).lower().strip()

    # Standardize common business abbreviations.
    abbreviation_patterns = {
        r"\bpharma\b": "pharmaceuticals",
        r"\bres\b": "research",
    }

    for pattern, replacement in (
        abbreviation_patterns.items()
    ):
        normalized = re.sub(
            pattern,
            replacement,
            normalized,
        )

    # Remove legal company suffixes.
    legal_suffix_pattern = (
        r"\b("
        r"pvt|private|ltd|limited|"
        r"inc|incorporated|llc|llp|"
        r"corp|corporation|ag|gmbh"
        r")\b"
    )

    normalized = re.sub(
        legal_suffix_pattern,
        " ",
        normalized,
    )

    # Replace punctuation with spaces.
    normalized = re.sub(
        r"[^a-z0-9\s]",
        " ",
        normalized,
    )

    # Collapse repeated whitespace.
    normalized = re.sub(
        r"\s+",
        " ",
        normalized,
    ).strip()

    return normalized


# Part C: Fuzzy Matching Engine & Threshold Routing
def read_input_files(config):
    """Read and validate the master and invoice CSV files."""

    paths = config["paths"]

    master_path = resolve_path(
        paths["master_vendors_csv"]
    )

    invoice_path = resolve_path(
        paths["raw_invoices_csv"]
    )

    if not master_path.exists():
        raise FileNotFoundError(
            f"Master vendor file not found: {master_path}"
        )

    if not invoice_path.exists():
        raise FileNotFoundError(
            f"Raw invoice file not found: {invoice_path}"
        )

    master_df = pd.read_csv(
        master_path,
        dtype=str,
    )

    invoice_df = pd.read_csv(
        invoice_path,
        dtype={
            "invoice_id": "string",
            "raw_vendor_name": "string",
        },
    )

    required_master_columns = {
        "vendor_id",
        "vendor_name",
        "country",
    }

    required_invoice_columns = {
        "invoice_id",
        "raw_vendor_name",
        "invoice_amount_usd",
        "invoice_date",
    }

    missing_master_columns = (
        required_master_columns
        - set(master_df.columns)
    )

    missing_invoice_columns = (
        required_invoice_columns
        - set(invoice_df.columns)
    )

    if missing_master_columns:
        raise ValueError(
            "Master vendor file is missing: "
            f"{sorted(missing_master_columns)}"
        )

    if missing_invoice_columns:
        raise ValueError(
            "Invoice file is missing: "
            f"{sorted(missing_invoice_columns)}"
        )

    invoice_df["invoice_id"] = (
        invoice_df["invoice_id"]
        .str.strip()
        .str.upper()
    )

    invoice_df["raw_vendor_name"] = (
        invoice_df["raw_vendor_name"]
        .str.strip()
    )

    invoice_df["invoice_amount_usd"] = (
        pd.to_numeric(
            invoice_df["invoice_amount_usd"],
            errors="raise",
        ).round(2)
    )

    invoice_df["invoice_date"] = (
        pd.to_datetime(
            invoice_df["invoice_date"],
            errors="raise",
        ).dt.date
    )

    if invoice_df["invoice_id"].isna().any():
        raise ValueError(
            "An invoice ID is missing."
        )

    if invoice_df["invoice_id"].duplicated().any():
        raise ValueError(
            "Duplicate invoice IDs were found."
        )

    if (
        invoice_df["invoice_amount_usd"] < 0
    ).any():
        raise ValueError(
            "Invoice amounts cannot be negative."
        )

    logging.info(
        "Read %s master vendors and %s invoices.",
        len(master_df),
        len(invoice_df),
    )

    return master_df, invoice_df


# Part C: Fuzzy Matching Engine & Threshold Routing
def create_master_lookup(master_df):
    """Map normalized master names to trusted vendor details."""

    master_lookup = {}

    for row in master_df.itertuples(
        index=False
    ):
        normalized_name = normalize_vendor_name(
            row.vendor_name
        )

        if not normalized_name:
            raise ValueError(
                f"Vendor {row.vendor_id} has an empty name."
            )

        if normalized_name in master_lookup:
            existing_vendor = master_lookup[
                normalized_name
            ]

            raise ValueError(
                "Two master vendors normalize to the "
                f"same name: {existing_vendor[0]} "
                f"and {row.vendor_id}."
            )

        master_lookup[normalized_name] = (
            str(row.vendor_id).strip().upper(),
            str(row.vendor_name).strip(),
        )

    if not master_lookup:
        raise ValueError(
            "No valid master vendors were found."
        )

    return master_lookup


# Part C: Fuzzy Matching Engine & Threshold Routing
def match_vendor_names(
    master_df,
    invoice_df,
    threshold,
):
    """Match invoice vendor names to the trusted master."""

    master_lookup = create_master_lookup(
        master_df
    )

    master_choices = list(
        master_lookup.keys()
    )

    auto_match_records = []
    manual_review_records = []

    exact_count = 0
    fuzzy_count = 0
    review_count = 0

    for invoice in invoice_df.itertuples(
        index=False
    ):
        raw_vendor_name = str(
            invoice.raw_vendor_name
        ).strip()

        normalized_invoice_name = (
            normalize_vendor_name(
                raw_vendor_name
            )
        )

        if not normalized_invoice_name:
            raise ValueError(
                f"Invoice {invoice.invoice_id} "
                "contains an empty vendor name."
            )

        # First attempt an exact match after normalization.
        if (
            normalized_invoice_name
            in master_lookup
        ):
            matched_normalized_name = (
                normalized_invoice_name
            )

            similarity_score = 100.00
            match_method = "EXACT"

        else:
            fuzzy_result = process.extractOne(
                normalized_invoice_name,
                master_choices,
                scorer=fuzz.token_sort_ratio,
            )

            if fuzzy_result is None:
                raise RuntimeError(
                    "Unable to calculate a fuzzy match."
                )

            (
                matched_normalized_name,
                raw_score,
                _,
            ) = fuzzy_result

            similarity_score = round(
                float(raw_score),
                2
            )

            match_method = "FUZZY"

        (
            matched_vendor_id,
            matched_vendor_name,
        ) = master_lookup[
            matched_normalized_name
        ]

        common_values = {
            "invoice_id": invoice.invoice_id,
            "raw_vendor_name": raw_vendor_name,
            "similarity_score": (
                similarity_score
            ),
            "invoice_amount_usd": (
                round(
                    float(
                        invoice.invoice_amount_usd
                    ),
                    2,
                )
            ),
            "invoice_date": invoice.invoice_date,
        }

        if similarity_score >= threshold:
            auto_match_records.append(
                {
                    **common_values,
                    "matched_vendor_id": (
                        matched_vendor_id
                    ),
                    "matched_vendor_name": (
                        matched_vendor_name
                    ),
                    "match_method": match_method,
                }
            )

            if match_method == "EXACT":
                exact_count += 1
            else:
                fuzzy_count += 1

        else:
            manual_review_records.append(
                {
                    **common_values,
                    "candidate_vendor_id": (
                        matched_vendor_id
                    ),
                    "candidate_vendor_name": (
                        matched_vendor_name
                    ),
                    "match_method": "REJECTED",
                }
            )

            review_count += 1

    auto_match_df = pd.DataFrame(
        auto_match_records,
        columns=AUTO_MATCH_COLUMNS,
    )

    manual_review_df = pd.DataFrame(
        manual_review_records,
        columns=MANUAL_REVIEW_COLUMNS,
    )

    return (
        auto_match_df,
        manual_review_df,
        exact_count,
        fuzzy_count,
        review_count,
    )


# Part C: Fuzzy Matching Engine & Threshold Routing
def match_with_configured_threshold(
    config,
    master_df,
    invoice_df,
):
    """Validate the configured threshold and match vendor names."""

    threshold = config[
        "matching"
    ].getfloat(
        "auto_match_threshold"
    )

    if not 0 <= threshold <= 100:
        raise ValueError(
            "Matching threshold must be "
            "between 0 and 100."
        )

    return match_vendor_names(
        master_df,
        invoice_df,
        threshold,
    )


# Part D: Persistence, Review Queue Export & Delivery
def export_manual_review(
    manual_review_df,
    output_file,
):
    """Export low-confidence matches for human review."""

    output_path = resolve_path(
        output_file
    )

    output_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    manual_review_df.to_csv(
        output_path,
        index=False,
        encoding="utf-8",
    )

    logging.info(
        "Manual-review file exported to %s.",
        output_path,
    )


# Part D: Persistence, Review Queue Export & Delivery
def load_auto_matches(
    engine,
    auto_match_df,
):
    """Replace standardized invoice staging data atomically."""

    with engine.begin() as connection:
        connection.execute(
            text(
                "truncate table "
                "stg_standardized_vendor_invoices"
            )
        )

        if not auto_match_df.empty:
            auto_match_df.to_sql(
                name=(
                    "stg_standardized_vendor_invoices"
                ),
                con=connection,
                if_exists="append",
                index=False,
                method="multi",
            )

    logging.info(
        "Loaded %s standardized invoices.",
        len(auto_match_df),
    )


# Part D: Persistence, Review Queue Export & Delivery
def verify_results(
    engine,
    auto_match_df,
    manual_review_df,
):
    """Verify the expected database and review counts."""

    with engine.connect() as connection:
        database_count = connection.execute(
            text(
                "select count(*) "
                "from "
                "stg_standardized_vendor_invoices"
            )
        ).scalar_one()

    if database_count != len(auto_match_df):
        raise RuntimeError(
            "Database count does not match the "
            "auto-match DataFrame."
        )

    if database_count != 6:
        raise RuntimeError(
            f"Expected 6 database records, "
            f"found {database_count}."
        )

    if len(manual_review_df) != 2:
        raise RuntimeError(
            "Expected 2 manual-review records, "
            f"found {len(manual_review_df)}."
        )

    expected_review_invoices = {
        "INV-5007",
        "INV-5008",
    }

    actual_review_invoices = set(
        manual_review_df["invoice_id"]
    )

    if (
        actual_review_invoices
        != expected_review_invoices
    ):
        raise RuntimeError(
            "Unexpected invoices were routed "
            "to manual review."
        )

    logging.info(
        "All verification checks passed."
    )


# Part D: Persistence, Review Queue Export & Delivery
def main():
    """Control the complete entity-standardization pipeline."""

    engine = None
    exit_code = 0

    setup_logging()

    logging.info(
        "%s_started_%s",
        script_name,
        current_timestamp(),
    )

    try:
        config = run_step(
            1,
            "Load and validate configuration",
            load_config,
        )

        engine = run_step(
            2,
            "Connect to PostgreSQL",
            create_database_engine,
            config,
        )

        run_step(
            3,
            "Initialize the destination table",
            initialize_database,
            engine,
            config["paths"]["sql_init_file"],
        )

        master_df, invoice_df = (
            run_step(
                4,
                "Read and validate input files",
                read_input_files,
                config,
            )
        )

        (
            auto_match_df,
            manual_review_df,
            exact_count,
            fuzzy_count,
            review_count,
        ) = run_step(
            5,
            "Normalize and match vendor names",
            match_with_configured_threshold,
            config,
            master_df,
            invoice_df,
        )

        run_step(
            6,
            "Export records for manual review",
            export_manual_review,
            manual_review_df,
            config["paths"][
                "manual_review_csv"
            ],
        )

        run_step(
            7,
            "Load standardized invoices",
            load_auto_matches,
            engine,
            auto_match_df,
        )

        run_step(
            8,
            "Verify processing results",
            verify_results,
            engine,
            auto_match_df,
            manual_review_df,
        )

        logging.info(
            "Processing summary | "
            "Total invoices: %s | "
            "Exact matches: %s | "
            "Fuzzy auto-matches: %s | "
            "Manual review: %s",
            len(invoice_df),
            exact_count,
            fuzzy_count,
            review_count,
        )

    except Exception as error:
        logging.exception(
            "Execution failed with exception details: %s",
            error,
        )

        exit_code = 1

    finally:
        if engine is not None:
            try:
                engine.dispose()

                logging.info(
                    "Database resources released."
                )
            except Exception as error:
                logging.exception(
                    "Error while releasing database "
                    "resources: %s",
                    error,
                )

                exit_code = 1

        logging.info(
            "%s_ended_%s",
            script_name,
            current_timestamp(),
        )

    return exit_code


if __name__ == "__main__":
    sys.exit(main())
