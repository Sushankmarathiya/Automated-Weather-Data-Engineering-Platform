"""Typed exception hierarchy for DATAFLOW transformation, validation, and loading."""

from __future__ import annotations


class ETLError(Exception):
    """Base exception for Silver/Gold ETL pipeline failures."""


class TransformationError(ETLError):
    """Raised when Bronze-to-Silver normalization or feature computation fails."""


class LoadError(ETLError):
    """Raised when Parquet or PostgreSQL warehouse loading fails."""


class DataValidationError(ETLError, ValueError):
    """Raised when critical Bronze, Silver, or Gold data quality checks fail."""
