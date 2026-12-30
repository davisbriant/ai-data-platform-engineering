"""Shared AWS identity helpers for DAG-level configuration resolution.

The AWS account ID is resolved at runtime from the host/worker's own boto3
credential chain via STS ``get_caller_identity`` - mirroring the canonical
pattern in ``dags/sync_lakehouse_to_duckdb.py`` - with no hard-coded account
ID in code, config YAML, or dbt profiles.

The ``includes/utils`` tree is a namespace package (no ``__init__.py``), so
either import style is supported:

    openfoodfacts.py:
        sys.path.append('/opt/airflow/dags/includes/utils')
        from aws_identity import ensure_aws_account_id_env
    wellrithms.py:
        from includes.utils.aws_identity import ensure_aws_account_id_env
"""

import os
import re

import boto3.session

_ACCOUNT_ID_RE = re.compile(r"\d{12}")


def resolve_aws_account_id() -> str:
    """Resolve this session's AWS account ID via STS ``get_caller_identity``.

    Raises ``ValueError`` when the call fails, the response has no
    ``Account`` key, or the value is not a 12-digit numeric string -
    no silent fallback.
    """
    try:
        identity = boto3.session.Session().client("sts").get_caller_identity()
    except Exception as exc:  # re-raise as one clear error type
        raise ValueError(f"STS get_caller_identity failed: {exc}") from exc

    account = identity.get("Account")
    if not (isinstance(account, str) and _ACCOUNT_ID_RE.fullmatch(account)):
        raise ValueError(
            f"Unexpected STS account ID (expected 12-digit numeric string): {account!r}"
        )
    return account


def ensure_aws_account_id_env() -> str:
    """Return a validated 12-digit AWS account ID.

    Prefers ``AWS_ACCOUNT_ID`` from the environment when already a valid
    12-digit value; otherwise resolves it from the worker's boto3 credential
    chain via STS. The resolved value is always written back to
    ``os.environ["AWS_ACCOUNT_ID"]`` so that dbt subprocesses rendering
    ``{{ env_var('AWS_ACCOUNT_ID') }}`` (see ``.dbt/profiles.yml``) observe
    the same value.

    Raises ``ValueError`` when no valid account ID can be resolved.
    """
    env_value = (os.environ.get("AWS_ACCOUNT_ID") or "").strip()
    account = env_value if _ACCOUNT_ID_RE.fullmatch(env_value) else resolve_aws_account_id()
    os.environ["AWS_ACCOUNT_ID"] = account
    return account
