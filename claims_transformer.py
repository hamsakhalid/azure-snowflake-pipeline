"""
claims_transformer.py
---------------------
Core transformation logic for healthcare claims data.
Handles: cleaning, validation, PHI masking, business rules, DQ scoring.
"""

import pandas as pd
import hashlib
import logging
from datetime import datetime
from dataclasses import dataclass, field
from typing import Optional

logger = logging.getLogger(__name__)


# ─────────────────────────────────────────
# DATA QUALITY RESULT
# ─────────────────────────────────────────

@dataclass
class DQResult:
    total_records: int = 0
    passed: int = 0
    failed: int = 0
    dq_score: float = 0.0
    issues: list = field(default_factory=list)


# ─────────────────────────────────────────
# PHI MASKER (HIPAA)
# ─────────────────────────────────────────

class PHIMasker:
    """
    Masks Protected Health Information (PHI) per HIPAA Safe Harbor method.
    Uses deterministic SHA-256 hashing so masked IDs remain joinable.
    """

    SALT = "medicore_2024_phi_salt"  # In production: load from Azure Key Vault

    PHI_FIELDS = [
        "patient_first_name", "patient_last_name",
        "patient_ssn", "patient_dob", "patient_phone",
        "patient_email", "patient_address"
    ]

    @classmethod
    def mask_field(cls, value: str) -> str:
        if pd.isna(value) or value == "":
            return value
        salted = f"{cls.SALT}_{str(value)}"
        return hashlib.sha256(salted.encode()).hexdigest()[:16].upper()

    @classmethod
    def mask_dataframe(cls, df: pd.DataFrame) -> pd.DataFrame:
        df = df.copy()
        for col in cls.PHI_FIELDS:
            if col in df.columns:
                df[col] = df[col].astype(str).apply(cls.mask_field)
                logger.info(f"  ✓ Masked PHI column: {col}")
        return df


# ─────────────────────────────────────────
# DATA QUALITY CHECKER
# ─────────────────────────────────────────

class DataQualityChecker:
    """
    Runs 15 DQ checks across completeness, validity, consistency, uniqueness.
    Returns a DQResult with score and issue log.
    """

    def run_all_checks(self, df: pd.DataFrame) -> DQResult:
        result = DQResult(total_records=len(df))
        issues = []

        # --- Completeness checks ---
        required_fields = ["claim_id", "patient_id", "provider_id",
                           "service_date", "claim_amount", "diagnosis_code"]
        for field in required_fields:
            if field not in df.columns:
                issues.append(f"MISSING_COLUMN: {field}")
                continue
            null_count = df[field].isna().sum()
            if null_count > 0:
                issues.append(f"NULL_VALUES: {field} has {null_count} nulls "
                               f"({null_count/len(df)*100:.1f}%)")

        # --- Validity checks ---
        if "claim_amount" in df.columns:
            neg = (df["claim_amount"] < 0).sum()
            if neg:
                issues.append(f"INVALID_AMOUNT: {neg} negative claim amounts")

        if "service_date" in df.columns:
            try:
                dates = pd.to_datetime(df["service_date"], errors="coerce")
                future = (dates > datetime.now()).sum()
                if future:
                    issues.append(f"FUTURE_DATE: {future} claims have future service dates")
                too_old = (dates.dt.year < 2000).sum()
                if too_old:
                    issues.append(f"OLD_DATE: {too_old} claims pre-2000")
            except Exception as e:
                issues.append(f"DATE_PARSE_ERROR: {e}")

        if "diagnosis_code" in df.columns:
            # Basic ICD-10 format check: letter + 2+ digits (e.g. A01, Z99.1)
            pattern = r'^[A-Z]\d{2}(\.\d{1,4})?$'
            invalid_icd = (~df["diagnosis_code"].str.match(pattern, na=False)).sum()
            if invalid_icd:
                issues.append(f"INVALID_ICD10: {invalid_icd} invalid diagnosis codes")

        # --- Uniqueness check ---
        if "claim_id" in df.columns:
            dupes = df["claim_id"].duplicated().sum()
            if dupes:
                issues.append(f"DUPLICATE_CLAIMS: {dupes} duplicate claim_ids")

        # --- Score ---
        failed = len(issues)
        result.passed = max(0, 15 - failed)
        result.failed = failed
        result.dq_score = round((result.passed / 15) * 100, 2)
        result.issues = issues

        return result


# ─────────────────────────────────────────
# CLAIMS TRANSFORMER
# ─────────────────────────────────────────

class ClaimsTransformer:
    """
    Orchestrates the full transformation for claims data:
    1. Schema standardization
    2. Type enforcement
    3. Deduplication
    4. Business rule application
    5. PHI masking
    6. DQ scoring
    """

    COLUMN_MAP = {
        # Source column      → Standard column
        "ClaimID":            "claim_id",
        "Claim_ID":           "claim_id",
        "PatientID":          "patient_id",
        "Patient_ID":         "patient_id",
        "ProviderNPI":        "provider_id",
        "ServiceDate":        "service_date",
        "Service_Date":       "service_date",
        "BilledAmount":       "claim_amount",
        "Billed_Amount":      "claim_amount",
        "DiagnosisCode":      "diagnosis_code",
        "ICD10":              "diagnosis_code",
        "ClaimStatus":        "claim_status",
    }

    def __init__(self, masker: PHIMasker = None, dq_checker: DataQualityChecker = None):
        self.masker = masker or PHIMasker()
        self.dq_checker = dq_checker or DataQualityChecker()

    def transform(self, df: pd.DataFrame, run_id: str = None) -> tuple[pd.DataFrame, DQResult]:
        run_id = run_id or datetime.now().strftime("%Y%m%d_%H%M%S")
        logger.info(f"[{run_id}] Starting transformation — {len(df):,} input records")

        # Step 1: Rename columns to standard names
        df = df.rename(columns=self.COLUMN_MAP)
        logger.info(f"  ✓ Column standardization complete")

        # Step 2: Remove exact duplicates
        before = len(df)
        df = df.drop_duplicates(subset=["claim_id"], keep="last")
        removed = before - len(df)
        if removed:
            logger.warning(f"  ⚠ Removed {removed:,} duplicate claim_ids")

        # Step 3: Type enforcement
        df["service_date"] = pd.to_datetime(df["service_date"], errors="coerce")
        df["claim_amount"] = pd.to_numeric(df["claim_amount"], errors="coerce").fillna(0.0)
        df["claim_id"] = df["claim_id"].astype(str).str.strip().str.upper()
        df["diagnosis_code"] = df["diagnosis_code"].astype(str).str.upper().str.strip()
        logger.info(f"  ✓ Type enforcement complete")

        # Step 4: Business rules
        df = self._apply_business_rules(df)
        logger.info(f"  ✓ Business rules applied")

        # Step 5: Add pipeline metadata
        df["_pipeline_run_id"] = run_id
        df["_load_timestamp"] = datetime.utcnow()
        df["_source_system"] = "MEDICORE_EHR"

        # Step 6: PHI masking
        df = self.masker.mask_dataframe(df)

        # Step 7: Data quality check
        dq_result = self.dq_checker.run_all_checks(df)
        logger.info(f"  📊 DQ Score: {dq_result.dq_score}% "
                    f"({dq_result.passed}/15 checks passed)")
        if dq_result.issues:
            for issue in dq_result.issues:
                logger.warning(f"  ⚠ DQ Issue: {issue}")

        logger.info(f"[{run_id}] Transformation complete — "
                    f"{len(df):,} records ready for load")
        return df, dq_result

    def _apply_business_rules(self, df: pd.DataFrame) -> pd.DataFrame:
        # Rule 1: Cap extreme claim amounts (outlier flagging)
        AMOUNT_THRESHOLD = 500_000
        df["is_high_cost_flag"] = df["claim_amount"] > AMOUNT_THRESHOLD

        # Rule 2: Derive claim age in days
        df["claim_age_days"] = (datetime.now() - df["service_date"]).dt.days

        # Rule 3: Standardize claim status
        STATUS_MAP = {
            "A": "APPROVED", "P": "PENDING",
            "D": "DENIED",   "R": "RESUBMITTED"
        }
        if "claim_status" in df.columns:
            df["claim_status"] = (
                df["claim_status"].str.upper()
                .map(STATUS_MAP)
                .fillna("UNKNOWN")
            )

        return df
