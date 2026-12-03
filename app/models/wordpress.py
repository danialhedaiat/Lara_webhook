"""SQLAlchemy mappings for existing WordPress/WooCommerce tables.

These are mappings only. This module never creates or migrates database tables.
"""

from datetime import datetime
from decimal import Decimal

from sqlalchemy import BigInteger, DateTime, Integer, Numeric, String, Text
from sqlalchemy.dialects.mysql import BIGINT, LONGTEXT
from sqlalchemy.orm import Mapped, mapped_column

from app.db.session import Base


class WordPressPost(Base):
    """Existing ``wp_posts`` records, including legacy WooCommerce orders."""

    __tablename__ = "wp_posts"

    id: Mapped[int] = mapped_column("ID", BIGINT(unsigned=True), primary_key=True, autoincrement=True)
    post_author: Mapped[int] = mapped_column(BIGINT(unsigned=True), nullable=False)
    post_date: Mapped[datetime] = mapped_column(DateTime, nullable=False)
    post_date_gmt: Mapped[datetime] = mapped_column(DateTime, nullable=False)
    post_content: Mapped[str] = mapped_column(LONGTEXT, nullable=False)
    post_title: Mapped[str] = mapped_column(Text, nullable=False)
    post_excerpt: Mapped[str] = mapped_column(Text, nullable=False)
    post_status: Mapped[str] = mapped_column(String(20), nullable=False)
    comment_status: Mapped[str] = mapped_column(String(20), nullable=False)
    ping_status: Mapped[str] = mapped_column(String(20), nullable=False)
    post_password: Mapped[str] = mapped_column(String(255), nullable=False)
    post_name: Mapped[str] = mapped_column(String(200), nullable=False)
    to_ping: Mapped[str] = mapped_column(Text, nullable=False)
    pinged: Mapped[str] = mapped_column(Text, nullable=False)
    post_modified: Mapped[datetime] = mapped_column(DateTime, nullable=False)
    post_modified_gmt: Mapped[datetime] = mapped_column(DateTime, nullable=False)
    post_content_filtered: Mapped[str] = mapped_column(LONGTEXT, nullable=False)
    post_parent: Mapped[int] = mapped_column(BIGINT(unsigned=True), nullable=False)
    guid: Mapped[str] = mapped_column(String(255), nullable=False)
    menu_order: Mapped[int] = mapped_column(Integer, nullable=False)
    post_type: Mapped[str] = mapped_column(String(20), nullable=False)
    post_mime_type: Mapped[str] = mapped_column(String(100), nullable=False)
    comment_count: Mapped[int] = mapped_column(BigInteger, nullable=False)


class WooCommerceHposOrder(Base):
    """Mapping for the existing HPOS table; the provided database report showed it empty."""

    __tablename__ = "wp_wc_orders"

    id: Mapped[int] = mapped_column(BIGINT(unsigned=True), primary_key=True, autoincrement=False)
    status: Mapped[str | None] = mapped_column(String(20), nullable=True)
    currency: Mapped[str | None] = mapped_column(String(10), nullable=True)
    type: Mapped[str | None] = mapped_column(String(20), nullable=True)
    tax_amount: Mapped[Decimal | None] = mapped_column(Numeric(26, 8), nullable=True)
    total_amount: Mapped[Decimal | None] = mapped_column(Numeric(26, 8), nullable=True)
    customer_id: Mapped[int | None] = mapped_column(BIGINT(unsigned=True), nullable=True)
    billing_email: Mapped[str | None] = mapped_column(String(320), nullable=True)
    date_created_gmt: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    date_updated_gmt: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    parent_order_id: Mapped[int | None] = mapped_column(BIGINT(unsigned=True), nullable=True)
    payment_method: Mapped[str | None] = mapped_column(String(100), nullable=True)
    payment_method_title: Mapped[str | None] = mapped_column(Text, nullable=True)
    transaction_id: Mapped[str | None] = mapped_column(String(100), nullable=True)
    ip_address: Mapped[str | None] = mapped_column(String(100), nullable=True)
    user_agent: Mapped[str | None] = mapped_column(Text, nullable=True)
    customer_note: Mapped[str | None] = mapped_column(Text, nullable=True)
