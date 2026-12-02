"""Pydantic path parameter models for the IFCB raw data service."""
from typing import Annotated, Literal

from ifcbkit.identifiers import parse_bin_id, parse_roi_id
from pydantic import AfterValidator, BaseModel, Field


def _valid_bin_id(value: str) -> str:
    parse_bin_id(value)  # raises ValueError on a malformed ID
    return value


def _valid_roi_id(value: str) -> str:
    parse_roi_id(value)  # raises ValueError on a malformed ID
    return value


# Malformed IDs fail request validation (422); well-formed IDs that don't
# exist are 404s from the handlers.
BinId = Annotated[str, AfterValidator(_valid_bin_id)]
RoiId = Annotated[str, AfterValidator(_valid_roi_id)]


class RawBinParams(BaseModel):
    """Path parameters for the raw_file endpoint."""
    bin_id: BinId = Field(..., description="ID of bin to retrieve.")
    extension: Literal["hdr", "adc", "roi"]


class RawBinArchiveParams(BaseModel):
    """Path parameters for the raw_archive_file endpoint."""
    bin_id: BinId = Field(..., description="ID of bin to retrieve.")
    extension: Literal["zip", "tgz"]


class BinIDParams(BaseModel):
    """Path parameter model with only bin_id."""
    bin_id: BinId = Field(..., description="ID of bin")


class ROIImageParams(BaseModel):
    """Path parameters for the roi_image endpoint."""
    roi_id: RoiId = Field(..., description="ID of ROI")
    extension: Literal["png", "jpg"]


class ROIArchiveParams(BaseModel):
    """Path parameters for the roi_archive endpoint."""
    bin_id: BinId = Field(..., description="ID of bin")
    extension: Literal["zip", "tar"]
