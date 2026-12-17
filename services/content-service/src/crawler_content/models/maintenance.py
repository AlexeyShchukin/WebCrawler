"""Private transaction scopes for multi-page keyword maintenance."""

from uuid import UUID

from sqlalchemy import BigInteger, Uuid
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.orm import Mapped, mapped_column

from crawler_content.models.base import Base


class KeywordMaintenanceScope(Base):
    __tablename__ = "keyword_maintenance_scopes"

    transaction_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    page_ids: Mapped[list[UUID]] = mapped_column(ARRAY(Uuid), nullable=False)
