"""SQLAlchemy mappings for existing WordPress/WooCommerce tables.

These are mappings only. This module never creates or migrates database tables.
"""

from datetime import datetime
from decimal import Decimal

from sqlalchemy import BigInteger, DateTime, Double, Integer, Numeric, SmallInteger, String, Text
from sqlalchemy.dialects.mysql import BIGINT, LONGTEXT, TINYINT
from sqlalchemy.orm import Mapped, mapped_column

from app.db.session import Base

# MySQL column types, with generic stand-ins so the same mappings also work on the
# SQLite database the tests build. Production only ever talks to MySQL.
UnsignedBigInt = BigInteger().with_variant(BIGINT(unsigned=True), "mysql").with_variant(Integer, "sqlite")
LongText = Text().with_variant(LONGTEXT, "mysql")
TinyInt = SmallInteger().with_variant(TINYINT(1), "mysql")


class WordPressPost(Base):
    """Existing ``wp_posts`` records, including legacy WooCommerce orders."""

    __tablename__ = "wp_posts"

    id: Mapped[int] = mapped_column("ID", UnsignedBigInt, primary_key=True, autoincrement=True)
    post_author: Mapped[int] = mapped_column(UnsignedBigInt, nullable=False)
    post_date: Mapped[datetime] = mapped_column(DateTime, nullable=False)
    post_date_gmt: Mapped[datetime] = mapped_column(DateTime, nullable=False)
    post_content: Mapped[str] = mapped_column(LongText, nullable=False)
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
    post_content_filtered: Mapped[str] = mapped_column(LongText, nullable=False)
    post_parent: Mapped[int] = mapped_column(UnsignedBigInt, nullable=False)
    guid: Mapped[str] = mapped_column(String(255), nullable=False)
    menu_order: Mapped[int] = mapped_column(Integer, nullable=False)
    post_type: Mapped[str] = mapped_column(String(20), nullable=False)
    post_mime_type: Mapped[str] = mapped_column(String(100), nullable=False)
    comment_count: Mapped[int] = mapped_column(BigInteger, nullable=False)


class WooCommerceHposOrder(Base):
    """Mapping for the existing HPOS table; the provided database report showed it empty."""

    __tablename__ = "wp_wc_orders"

    id: Mapped[int] = mapped_column(UnsignedBigInt, primary_key=True, autoincrement=False)
    status: Mapped[str | None] = mapped_column(String(20), nullable=True)
    currency: Mapped[str | None] = mapped_column(String(10), nullable=True)
    type: Mapped[str | None] = mapped_column(String(20), nullable=True)
    tax_amount: Mapped[Decimal | None] = mapped_column(Numeric(26, 8), nullable=True)
    total_amount: Mapped[Decimal | None] = mapped_column(Numeric(26, 8), nullable=True)
    customer_id: Mapped[int | None] = mapped_column(UnsignedBigInt, nullable=True)
    billing_email: Mapped[str | None] = mapped_column(String(320), nullable=True)
    date_created_gmt: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    date_updated_gmt: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    parent_order_id: Mapped[int | None] = mapped_column(UnsignedBigInt, nullable=True)
    payment_method: Mapped[str | None] = mapped_column(String(100), nullable=True)
    payment_method_title: Mapped[str | None] = mapped_column(Text, nullable=True)
    transaction_id: Mapped[str | None] = mapped_column(String(100), nullable=True)
    ip_address: Mapped[str | None] = mapped_column(String(100), nullable=True)
    user_agent: Mapped[str | None] = mapped_column(Text, nullable=True)
    customer_note: Mapped[str | None] = mapped_column(Text, nullable=True)


class WordPressPostMeta(Base):
    """``wp_postmeta``: product fields such as ``_sku``, ``_stock`` and ``_regular_price``."""

    __tablename__ = "wp_postmeta"

    meta_id: Mapped[int] = mapped_column(UnsignedBigInt, primary_key=True, autoincrement=True)
    post_id: Mapped[int] = mapped_column(UnsignedBigInt, nullable=False, default=0)
    meta_key: Mapped[str | None] = mapped_column(String(255), nullable=True)
    meta_value: Mapped[str | None] = mapped_column(LongText, nullable=True)


class WooCommerceProductLookup(Base):
    """``wp_wc_product_meta_lookup``: WooCommerce's denormalized copy used by shop filters."""

    __tablename__ = "wp_wc_product_meta_lookup"

    product_id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    sku: Mapped[str | None] = mapped_column(String(100), default="")
    global_unique_id: Mapped[str | None] = mapped_column(String(100), default="")
    virtual: Mapped[int | None] = mapped_column(TinyInt, default=0)
    downloadable: Mapped[int | None] = mapped_column(TinyInt, default=0)
    min_price: Mapped[Decimal | None] = mapped_column(Numeric(19, 4), nullable=True)
    max_price: Mapped[Decimal | None] = mapped_column(Numeric(19, 4), nullable=True)
    onsale: Mapped[int | None] = mapped_column(TinyInt, default=0)
    stock_quantity: Mapped[float | None] = mapped_column(Double, nullable=True)
    stock_status: Mapped[str | None] = mapped_column(String(100), default="instock")
    rating_count: Mapped[int | None] = mapped_column(BigInteger, default=0)
    average_rating: Mapped[Decimal | None] = mapped_column(Numeric(3, 2), default=0)
    total_sales: Mapped[int | None] = mapped_column(BigInteger, default=0)
    tax_status: Mapped[str | None] = mapped_column(String(100), default="taxable")
    tax_class: Mapped[str | None] = mapped_column(String(100), default="")


class WordPressTerm(Base):
    """``wp_terms``."""

    __tablename__ = "wp_terms"

    term_id: Mapped[int] = mapped_column(UnsignedBigInt, primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String(200), nullable=False, default="")
    slug: Mapped[str] = mapped_column(String(200), nullable=False, default="")
    term_group: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)


class WordPressTermTaxonomy(Base):
    """``wp_term_taxonomy``: a term within a taxonomy, e.g. ``outofstock`` in ``product_visibility``."""

    __tablename__ = "wp_term_taxonomy"

    term_taxonomy_id: Mapped[int] = mapped_column(UnsignedBigInt, primary_key=True, autoincrement=True)
    term_id: Mapped[int] = mapped_column(UnsignedBigInt, nullable=False, default=0)
    taxonomy: Mapped[str] = mapped_column(String(32), nullable=False, default="")
    description: Mapped[str] = mapped_column(LongText, nullable=False, default="")
    parent: Mapped[int] = mapped_column(UnsignedBigInt, nullable=False, default=0)
    count: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)


class WordPressTermRelationship(Base):
    """``wp_term_relationships``: which posts carry which term."""

    __tablename__ = "wp_term_relationships"

    object_id: Mapped[int] = mapped_column(UnsignedBigInt, primary_key=True, default=0)
    term_taxonomy_id: Mapped[int] = mapped_column(UnsignedBigInt, primary_key=True, default=0)
    term_order: Mapped[int] = mapped_column(Integer, nullable=False, default=0)


class WordPressOption(Base):
    """``wp_options``, including transients (``_transient_*``)."""

    __tablename__ = "wp_options"

    option_id: Mapped[int] = mapped_column(UnsignedBigInt, primary_key=True, autoincrement=True)
    option_name: Mapped[str] = mapped_column(String(191), nullable=False, default="", unique=True)
    option_value: Mapped[str] = mapped_column(LongText, nullable=False, default="")
    autoload: Mapped[str] = mapped_column(String(20), nullable=False, default="yes")


class WooCommerceOrderItem(Base):
    """``wp_woocommerce_order_items``: lines of a (legacy, posts-stored) order. Read only."""

    __tablename__ = "wp_woocommerce_order_items"

    order_item_id: Mapped[int] = mapped_column(UnsignedBigInt, primary_key=True, autoincrement=True)
    order_item_name: Mapped[str] = mapped_column(Text, nullable=False, default="")
    order_item_type: Mapped[str] = mapped_column(String(200), nullable=False, default="")
    order_id: Mapped[int] = mapped_column(UnsignedBigInt, nullable=False)


class WooCommerceOrderItemMeta(Base):
    """``wp_woocommerce_order_itemmeta``: ``_product_id``, ``_variation_id``, ``_qty``, ``_reduced_stock``."""

    __tablename__ = "wp_woocommerce_order_itemmeta"

    meta_id: Mapped[int] = mapped_column(UnsignedBigInt, primary_key=True, autoincrement=True)
    order_item_id: Mapped[int] = mapped_column(UnsignedBigInt, nullable=False)
    meta_key: Mapped[str | None] = mapped_column(String(255), nullable=True)
    meta_value: Mapped[str | None] = mapped_column(LongText, nullable=True)
