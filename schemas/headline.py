from datetime import datetime

from pydantic import BaseModel, ConfigDict, computed_field, Field


class HeadlineResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    source: str
    headline: str
    description: str | None = None
    content: str | None = None
    published_at: datetime | None = None
    sentiment_score: float | None = None

    # Raw DB fields
    keywords_detected: str | None = None
    categories: str | None = None

    matched_keywords_count: int = 0
    impact_score: int = 0

    url: str
    timestamp: datetime

    @computed_field
    @property
    def keyword_list(self) -> list[str]:
        if not self.keywords_detected:
            return []

        return [
            keyword.strip()
            for keyword in self.keywords_detected.split(",")
            if keyword.strip()
        ]

    @computed_field
    @property
    def category_list(self) -> list[str]:
        if not self.categories:
            return []

        return [
            category.strip()
            for category in self.categories.split(",")
            if category.strip()
        ]

class IngestionResponse(BaseModel):
    """
    Response returned by news ingestion operations.

    Mutually exclusive outcome counts for a completed run:
        fetched == invalid + duplicates + rejected + saved + failed

    fetched    raw articles received
    invalid    failed normalisation / required-field validation
    duplicates URL already in the batch or DB (incl. confirmed concurrent duplicates)
    rejected   valid, unique, but dropped by RelevanceFilter
    saved      committed to the database
    failed     could not complete processing/persistence (operational failure)

    `rejected` and `failed` default to 0 so existing producers (e.g. NewsService)
    remain valid; they just won't populate them.
    """

    success: bool

    endpoint: str

    fetched: int

    saved: int

    duplicates: int

    invalid: int

    rejected: int = 0

    failed: int = 0

    errors: list[str]

    fallback_used: bool

    processed_at: datetime

    stored_ids: list[int] = Field(default_factory=list)

    error: str | None = None