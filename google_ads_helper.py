from __future__ import annotations

import datetime
import json
import math
import os
import re
from dataclasses import dataclass
from typing import Any, Dict, Iterable, List, Optional, Tuple

from google.ads.googleads.client import GoogleAdsClient
from google.ads.googleads.errors import GoogleAdsException
from google.api_core import exceptions as google_api_exceptions
from google.protobuf.field_mask_pb2 import FieldMask


@dataclass(frozen=True)
class CustomerPerformanceRow:
    customer_id: str
    customer_name: str
    clicks: int
    impressions: int
    cost: float
    conversions: float


@dataclass(frozen=True)
class CampaignPerformanceRow:
    """Chỉ số ngày hôm qua theo từng chiến dịch (GAQL `FROM campaign`)."""

    customer_id: str
    customer_name: str
    campaign_id: str
    campaign_name: str
    clicks: int
    impressions: int
    cost: float
    conversions: float


@dataclass(frozen=True)
class CampaignMetadataRow:
    """Thông tin chiến dịch (không theo ngày): id, tên, trạng thái, loại kênh."""

    customer_id: str
    customer_name: str
    campaign_id: str
    campaign_name: str
    status: str
    advertising_channel_type: str


@dataclass(frozen=True)
class CampaignBiddingRow:
    """Mục tiêu bidding cấu hình trên chiến dịch (target CPA/ROAS), không phải CPA thực tế."""

    customer_id: str
    customer_name: str
    campaign_id: str
    campaign_name: str
    status: str
    bidding_strategy_type: str
    target_cpa: Optional[float]
    target_roas: Optional[float]
    bidding_strategy_resource: str


@dataclass(frozen=True)
class KeywordPerformanceRow:
    """Chỉ số ngày hôm qua theo từng từ khóa (GAQL `FROM keyword_view`)."""

    customer_id: str
    customer_name: str
    campaign_id: str
    campaign_name: str
    ad_group_id: str
    ad_group_name: str
    criterion_id: str
    keyword_text: str
    match_type: str
    clicks: int
    impressions: int
    cost: float
    conversions: float


# GAQL predefined date ranges (segments.date DURING …). Dùng cho MCP / báo cáo kỳ.
ALLOWED_MCP_DATE_RANGES: Tuple[str, ...] = ("TODAY", "YESTERDAY", "LAST_7_DAYS", "LAST_14_DAYS", "LAST_30_DAYS")
_MCP_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
# Google Ads API bắt buộc LIMIT trên change_event; 10000 là trần nền tảng (không phải giới hạn app).
CHANGE_EVENT_GAQL_LIMIT = 10000


@dataclass(frozen=True)
class McpDateFilter:
    """Kỳ báo cáo MCP: GAQL literal DURING … hoặc BETWEEN 'YYYY-MM-DD' AND '…'."""

    label: str
    gaql_predicate: str
    start_date: Optional[str] = None
    end_date: Optional[str] = None
    is_custom: bool = False


@dataclass(frozen=True)
class CustomerPeriodMetricsRow:
    """Tổng metrics cấp tài khoản trong khoảng ngày GAQL (đã gộp nhiều ngày)."""

    customer_id: str
    customer_name: str
    date_range: str
    clicks: int
    impressions: int
    cost: float
    conversions: float
    cpa: Optional[float]


@dataclass(frozen=True)
class CampaignPeriodMetricsRow:
    """Metrics theo chiến dịch trong khoảng ngày (đã gộp theo campaign)."""

    customer_id: str
    customer_name: str
    campaign_id: str
    campaign_name: str
    date_range: str
    clicks: int
    impressions: int
    cost: float
    conversions: float
    cpa: Optional[float]


@dataclass(frozen=True)
class KeywordPeriodMetricsRow:
    """Keyword (keyword_view) đã gộp theo khoảng ngày."""

    customer_id: str
    customer_name: str
    campaign_id: str
    campaign_name: str
    ad_group_id: str
    ad_group_name: str
    criterion_id: str
    keyword_text: str
    match_type: str
    date_range: str
    clicks: int
    impressions: int
    cost: float
    conversions: float
    cpa: Optional[float]


@dataclass(frozen=True)
class SearchTermPeriodMetricsRow:
    """Cụm từ tìm kiếm thực tế (search_term_view), đã gộp theo khoảng ngày."""

    customer_id: str
    customer_name: str
    campaign_id: str
    campaign_name: str
    ad_group_id: str
    ad_group_name: str
    search_term: str
    date_range: str
    clicks: int
    impressions: int
    cost: float
    conversions: float
    cpa: Optional[float]


@dataclass(frozen=True)
class PmaxSearchTermInsightRow:
    """Search term insights cho PMax (campaign_search_term_insight), gộp theo kỳ."""

    customer_id: str
    customer_name: str
    campaign_id: str
    campaign_name: str
    insight_id: str
    category_label: str
    search_subcategory: str
    search_term: str
    date_range: str
    clicks: int
    impressions: int
    cost: float
    conversions: float
    cpa: Optional[float]


@dataclass(frozen=True)
class CampaignBudgetPeriodRow:
    """Campaign + ngân sách ngày (amount_micros) + metrics gộp trong kỳ — phục vụ CPA / pacing."""

    customer_id: str
    customer_name: str
    campaign_id: str
    campaign_name: str
    status: str
    date_range: str
    daily_budget: float
    clicks: int
    impressions: int
    cost: float
    conversions: float
    cpa: Optional[float]


@dataclass(frozen=True)
class AdPeriodMetricsRow:
    """Quảng cáo (ad_group_ad) — metrics gộp trong kỳ."""

    customer_id: str
    customer_name: str
    campaign_id: str
    campaign_name: str
    ad_group_id: str
    ad_group_name: str
    ad_id: str
    ad_name: str
    ad_type: str
    date_range: str
    clicks: int
    impressions: int
    cost: float
    conversions: float
    cpa: Optional[float]


@dataclass(frozen=True)
class NegativeKeywordRow:
    """Từ khóa phủ định (campaign hoặc ad group). Không gắn segments.date."""

    level: str  # "campaign" | "ad_group"
    customer_id: str
    campaign_id: str
    campaign_name: str
    ad_group_id: str
    ad_group_name: str
    criterion_id: str
    keyword_text: str
    match_type: str


@dataclass(frozen=True)
class KeywordStatusRow:
    """
    Snapshot trạng thái + giá thầu keyword (ad_group_criterion).
    Tương đương cột Trạng thái / CPC tối đa / ước tính first-page trên UI Keywords.
    """

    customer_id: str
    customer_name: str
    campaign_id: str
    campaign_name: str
    ad_group_id: str
    ad_group_name: str
    criterion_id: str
    keyword_text: str
    match_type: str
    status: str
    primary_status: str
    primary_status_reasons: Tuple[str, ...]
    cpc_bid: Optional[float]
    effective_cpc_bid: Optional[float]
    first_page_cpc: Optional[float]
    top_of_page_cpc: Optional[float]
    first_position_cpc: Optional[float]


@dataclass(frozen=True)
class CreateCampaignResult:
    """Kết quả tạo campaign mới qua Google Ads API mutate."""

    customer_id: str
    campaign_type: str
    campaign_id: str
    campaign_resource_name: str
    budget_resource_name: str
    status: str
    ad_group_id: str = ""
    ad_group_resource_name: str = ""
    asset_group_resource_name: str = ""
    ad_resource_name: str = ""
    keyword_count: int = 0
    bidding_strategy: str = ""
    max_cpc_ceiling: Optional[float] = None
    target_search_network: Optional[bool] = None
    positive_geo_target_type: str = ""
    ad_schedule_count: int = 0


@dataclass(frozen=True)
class AddNegativeKeywordsResult:
    """Kết quả thêm từ khóa phủ định (campaign hoặc ad group)."""

    customer_id: str
    level: str
    campaign_id: str
    ad_group_id: str
    added_count: int
    resource_names: Tuple[str, ...]


# Header Structured Snippet hợp lệ (EN + VI). Key = chuẩn hóa không dấu/khoảng trắng.
# Nguồn: https://developers.google.com/google-ads/api/data/structured-snippet-headers
_STRUCTURED_SNIPPET_HEADERS: Dict[str, Tuple[str, ...]] = {
    "brands": ("Brands", "Thương hiệu"),
    "amenities": ("Amenities", "Tiện nghi"),
    "styles": ("Styles", "Kiểu"),
    "types": ("Types", "Loại"),
    "destinations": ("Destinations", "Điểm đến"),
    "service catalog": ("Service catalog", "Dịch vụ"),
    "services": ("Service catalog", "Dịch vụ"),
    "service_catalog": ("Service catalog", "Dịch vụ"),
    "courses": ("Courses", "Khóa học"),
    "neighborhoods": ("Neighborhoods", "Vùng lân cận"),
    "shows": ("Shows", "Chương trình"),
    "insurance coverage": ("Insurance coverage", "Phạm vi bảo hiểm"),
    "insurance_coverage": ("Insurance coverage", "Phạm vi bảo hiểm"),
    "degree programs": ("Degree programs", "Cấp bằng"),
    "degree_programs": ("Degree programs", "Cấp bằng"),
    "featured hotels": ("Featured hotels", "Khách sạn nổi bật"),
    "featured_hotels": ("Featured hotels", "Khách sạn nổi bật"),
    "models": ("Models", "Model"),
}
# Lookup ngược: chuỗi header chính xác (case-sensitive) → chính nó
_STRUCTURED_SNIPPET_HEADER_EXACT: Dict[str, str] = {}
for _canon_en, _canon_vi in {
    ("Brands", "Thương hiệu"),
    ("Amenities", "Tiện nghi"),
    ("Styles", "Kiểu"),
    ("Types", "Loại"),
    ("Destinations", "Điểm đến"),
    ("Service catalog", "Dịch vụ"),
    ("Courses", "Khóa học"),
    ("Neighborhoods", "Vùng lân cận"),
    ("Shows", "Chương trình"),
    ("Insurance coverage", "Phạm vi bảo hiểm"),
    ("Degree programs", "Cấp bằng"),
    ("Featured hotels", "Khách sạn nổi bật"),
    ("Models", "Model"),
}:
    _STRUCTURED_SNIPPET_HEADER_EXACT[_canon_en] = _canon_en
    _STRUCTURED_SNIPPET_HEADER_EXACT[_canon_vi] = _canon_vi


def normalize_structured_snippet_header(raw: str, *, prefer_locale: str = "vi") -> str:
    """
    Chuẩn hóa header Structured Snippet về đúng chuỗi Google chấp nhận.
    prefer_locale: 'vi' → dùng bản Việt nếu có (vd Dịch vụ); 'en' → Service catalog.
    """
    text = str(raw or "").strip()
    if not text:
        raise GoogleAdsHelperError("Thiếu header Structured Snippet.")
    if text in _STRUCTURED_SNIPPET_HEADER_EXACT:
        return _STRUCTURED_SNIPPET_HEADER_EXACT[text]
    key = text.lower().replace("-", " ").replace("_", " ")
    key = " ".join(key.split())
    # alias không dấu / snake
    aliases = {
        "dich vu": "service catalog",
        "thuong hieu": "brands",
        "tien nghi": "amenities",
        "kieu": "styles",
        "loai": "types",
        "diem den": "destinations",
        "khoa hoc": "courses",
        "vung lan can": "neighborhoods",
        "chuong trinh": "shows",
        "pham vi bao hiem": "insurance coverage",
        "cap bang": "degree programs",
        "khach san noi bat": "featured hotels",
    }
    key = aliases.get(key, key.replace(" ", " "))
    # snake → space
    key2 = key.replace("_", " ")
    pair = _STRUCTURED_SNIPPET_HEADERS.get(key) or _STRUCTURED_SNIPPET_HEADERS.get(key2)
    if not pair:
        # thử match không phân biệt hoa thường với exact list
        for exact in _STRUCTURED_SNIPPET_HEADER_EXACT:
            if exact.lower() == text.lower():
                return exact
        allowed = ", ".join(sorted({en for en, _vi in {
            ("Brands", "Thương hiệu"),
            ("Amenities", "Tiện nghi"),
            ("Styles", "Kiểu"),
            ("Types", "Loại"),
            ("Destinations", "Điểm đến"),
            ("Service catalog", "Dịch vụ"),
            ("Courses", "Khóa học"),
            ("Neighborhoods", "Vùng lân cận"),
            ("Shows", "Chương trình"),
            ("Insurance coverage", "Phạm vi bảo hiểm"),
            ("Degree programs", "Cấp bằng"),
            ("Featured hotels", "Khách sạn nổi bật"),
            ("Models", "Model"),
        }}))
        raise GoogleAdsHelperError(
            f"Header Structured Snippet không hợp lệ: {text!r}. "
            f"Dùng đúng chuỗi Google (EN hoặc VI), ví dụ: {allowed}."
        )
    en, vi = pair
    return vi if str(prefer_locale or "vi").lower().startswith("vi") else en


@dataclass(frozen=True)
class AddCampaignExtensionsResult:
    """Kết quả gắn extension (asset) lên customer / campaign / ad group."""

    customer_id: str
    level: str  # customer | campaign | ad_group
    campaign_id: str
    ad_group_id: str
    sitelink_count: int
    callout_count: int
    structured_snippet_count: int
    call_added: bool
    asset_resource_names: Tuple[str, ...]
    asset_link_resource_names: Tuple[str, ...]
    # Alias cũ — giữ để agent/JSON cũ không vỡ
    campaign_asset_resource_names: Tuple[str, ...] = ()


@dataclass(frozen=True)
class AddAdGroupResult:
    """Kết quả thêm ad group Search (+ keywords + RSA) vào campaign có sẵn."""

    customer_id: str
    campaign_id: str
    campaign_name: str
    ad_group_id: str
    ad_group_resource_name: str
    ad_resource_name: str
    keyword_count: int
    status: str


@dataclass(frozen=True)
class UpdateResponsiveSearchAdResult:
    customer_id: str
    ad_group_id: str
    ad_id: str
    ad_group_ad_resource_name: str
    updated_fields: Tuple[str, ...]


@dataclass(frozen=True)
class UpdateAdGroupResult:
    customer_id: str
    ad_group_id: str
    ad_group_resource_name: str
    updated_fields: Tuple[str, ...]


@dataclass(frozen=True)
class UpdateKeywordBidsResult:
    customer_id: str
    ad_group_id: str
    updated_count: int
    resource_names: Tuple[str, ...]


@dataclass(frozen=True)
class AddKeywordsResult:
    """Kết quả thêm keyword vào ad group Search có sẵn."""

    customer_id: str
    ad_group_id: str
    campaign_id: str
    added_count: int
    resource_names: Tuple[str, ...]


@dataclass(frozen=True)
class RemoveKeywordsResult:
    """Kết quả xóa keyword khỏi ad group."""

    customer_id: str
    ad_group_id: str
    removed_count: int
    resource_names: Tuple[str, ...]


@dataclass(frozen=True)
class ResponsiveSearchAdDetail:
    """Snapshot copy RSA (headlines / descriptions / URL) — không gắn metrics kỳ."""

    customer_id: str
    customer_name: str
    campaign_id: str
    campaign_name: str
    ad_group_id: str
    ad_group_name: str
    ad_id: str
    status: str
    final_urls: Tuple[str, ...]
    headlines: Tuple[str, ...]
    descriptions: Tuple[str, ...]
    path1: str
    path2: str


@dataclass(frozen=True)
class AdGroupMetadataRow:
    """Danh sách ad group (metadata), bỏ REMOVED."""

    customer_id: str
    customer_name: str
    campaign_id: str
    campaign_name: str
    ad_group_id: str
    ad_group_name: str
    status: str
    ad_group_type: str
    cpc_bid: Optional[float]


@dataclass(frozen=True)
class UpdateCampaignResult:
    customer_id: str
    campaign_id: str
    campaign_resource_name: str
    updated_fields: Tuple[str, ...]


@dataclass(frozen=True)
class SetAdScheduleResult:
    """Kết quả cài đặt/thay thế lịch chạy quảng cáo (Ad Schedule) cho campaign."""

    customer_id: str
    campaign_id: str
    removed_count: int
    added_count: int
    resource_names: Tuple[str, ...]


@dataclass(frozen=True)
class RemoveExtensionsResult:
    """Kết quả xóa asset extension (Sitelink / Callout / Structured Snippet / Call) ở cấp customer / campaign / ad_group."""

    customer_id: str
    level: str
    campaign_id: str
    ad_group_id: str
    removed_count: int
    removed_resource_names: Tuple[str, ...]
    by_field_type: Dict[str, int]


@dataclass(frozen=True)
class UpdateCampaignBudgetResult:
    customer_id: str
    campaign_id: str
    budget_resource_name: str
    old_daily_budget: Optional[float]
    new_daily_budget: float


@dataclass(frozen=True)
class RecommendationRow:
    """Một đề xuất Google Ads (tab Đề xuất)."""

    customer_id: str
    resource_name: str
    recommendation_id: str
    type: str
    campaign_id: str
    ad_group_id: str
    dismissed: bool


@dataclass(frozen=True)
class DismissRecommendationsResult:
    customer_id: str
    dismissed_count: int
    resource_names: Tuple[str, ...]


@dataclass(frozen=True)
class CampaignOptimizationScoreRow:
    campaign_id: str
    campaign_name: str
    status: str
    advertising_channel_type: str
    optimization_score: Optional[float]
    optimization_score_percent: Optional[float]


@dataclass(frozen=True)
class OptimizationScoreResult:
    """Điểm tối ưu hóa (Optimization score) cấp tài khoản và từng campaign."""

    customer_id: str
    descriptive_name: str
    optimization_score: Optional[float]
    optimization_score_percent: Optional[float]
    optimization_score_weight: Optional[float]
    campaigns: Tuple[CampaignOptimizationScoreRow, ...]


@dataclass(frozen=True)
class KeywordIdeaRow:
    """Ý tưởng từ khóa từ KeywordPlanIdeaService.GenerateKeywordIdeas (Keyword Planner)."""

    keyword_text: str
    avg_monthly_searches: int
    competition: str
    competition_index: Optional[int]
    low_top_of_page_bid: Optional[float]
    high_top_of_page_bid: Optional[float]
    monthly_search_volumes: Tuple[Dict[str, Any], ...]


@dataclass(frozen=True)
class AdGroupPeriodMetricsRow:
    """Nhóm quảng cáo — metrics gộp trong kỳ."""

    customer_id: str
    customer_name: str
    campaign_id: str
    campaign_name: str
    ad_group_id: str
    ad_group_name: str
    date_range: str
    clicks: int
    impressions: int
    cost: float
    conversions: float
    cpa: Optional[float]


@dataclass(frozen=True)
class KeywordQualityPeriodRow:
    """Quality score (lịch sử) theo keyword; lấy bản ghi mới nhất theo segments.date trong kỳ."""

    customer_id: str
    campaign_id: str
    campaign_name: str
    ad_group_id: str
    ad_group_name: str
    criterion_id: str
    keyword_text: str
    match_type: str
    date_range: str
    latest_segment_date: str
    historical_quality_score: str
    historical_creative_quality_score: str
    historical_landing_page_quality_score: str


@dataclass(frozen=True)
class AudiencePeriodMetricsRow:
    """Đối tượng (ad_group_audience_view) — metrics gộp kỳ."""

    customer_id: str
    campaign_id: str
    campaign_name: str
    ad_group_id: str
    ad_group_name: str
    criterion_id: str
    audience_display_name: str
    criterion_type: str
    date_range: str
    clicks: int
    impressions: int
    cost: float
    conversions: float
    cpa: Optional[float]


@dataclass(frozen=True)
class AssetPeriodMetricsRow:
    """Asset trong asset group (PMax / asset) — metrics gộp kỳ."""

    customer_id: str
    campaign_id: str
    campaign_name: str
    asset_group_id: str
    asset_group_name: str
    asset_id: str
    asset_name: str
    asset_type: str
    date_range: str
    clicks: int
    impressions: int
    cost: float
    conversions: float
    cpa: Optional[float]


@dataclass(frozen=True)
class ChangeEventRow:
    """Sự kiện thay đổi (change_event)."""

    change_date_time: str
    change_resource_type: str
    user_email: str
    client_type: str
    resource_name: str
    changed_fields: str


@dataclass(frozen=True)
class AuctionInsightRow:
    """Search Auction Insights (theo campaign + domain đối thủ / bạn). Tỷ lệ = thập phân 0–1."""

    customer_id: str
    campaign_id: str
    campaign_name: str
    display_domain: str
    date_range: str
    impression_share: Optional[float]
    overlap_rate: Optional[float]
    outranking_share: Optional[float]
    top_impression_percentage: Optional[float]
    absolute_top_impression_percentage: Optional[float]
    position_above_rate: Optional[float]


class GoogleAdsHelperError(RuntimeError):
    """App-friendly wrapper for surfacing Google Ads errors."""


def format_vnd_thousands(amount: Optional[float]) -> str:
    """
    Hiển thị chi phí dạng VND: làm tròn đến đồng, phân tách hàng nghìn bằng dấu chấm
    (mỗi nhóm sau dấu chấm đúng 3 chữ số, ví dụ 545.891 ₫).

    Giả định `amount` đã là đơn vị tiền của tài khoản (API trả đúng loại tiền billing).
    """
    v = int(round(float(amount or 0)))
    neg = v < 0
    v = abs(v)
    s = f"{v:,}".replace(",", ".")
    return f"{'-' if neg else ''}{s} ₫"


@dataclass(frozen=True)
class ChildAccount:
    customer_id: str
    customer_name: str
    is_manager: bool
    level: int
    status: str


def _format_googleads_exception(ex: GoogleAdsException) -> str:
    parts = [
        f"Request ID: {getattr(ex, 'request_id', 'unknown')}",
        f"Status: {getattr(ex, 'error', None) and ex.error.code().name}",
    ]
    for err in ex.failure.errors:
        msg = err.message
        loc = ""
        if err.location and err.location.field_path_elements:
            loc = " @ " + ".".join(e.field_name for e in err.location.field_path_elements)
        parts.append(f"- {msg}{loc}")
    return "\n".join(parts)


def normalize_mcp_date_range(raw: Optional[str]) -> str:
    """
    Chuẩn hóa date_range cho GAQL `segments.date DURING …`.
    Chỉ chấp nhận literal an toàn (chống injection vào query).
    """
    s = (raw or "YESTERDAY").strip().upper()
    if s not in ALLOWED_MCP_DATE_RANGES:
        allowed = ", ".join(ALLOWED_MCP_DATE_RANGES)
        raise GoogleAdsHelperError(f"date_range không hợp lệ: {raw!r}. Chọn một trong: {allowed}")
    return s


def _parse_mcp_iso_date(raw: str) -> datetime.date:
    s = (raw or "").strip()
    if not _MCP_ISO_DATE_RE.match(s):
        raise GoogleAdsHelperError(f"Ngày không hợp lệ: {raw!r}. Dùng định dạng YYYY-MM-DD.")
    try:
        return datetime.date.fromisoformat(s)
    except ValueError as e:
        raise GoogleAdsHelperError(f"Ngày không hợp lệ: {raw!r}.") from e


def resolve_mcp_date_filter(
    *,
    date_range: Optional[str] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
) -> McpDateFilter:
    """
    Ưu tiên start_date + end_date (GAQL BETWEEN). Nếu không có thì dùng date_range (GAQL DURING).
    """
    sd_raw = (start_date or "").strip()
    ed_raw = (end_date or "").strip()
    if sd_raw or ed_raw:
        if not sd_raw or not ed_raw:
            raise GoogleAdsHelperError("Cần cả start_date và end_date (YYYY-MM-DD) cho khoảng tùy chỉnh.")
        d0 = _parse_mcp_iso_date(sd_raw)
        d1 = _parse_mcp_iso_date(ed_raw)
        if d0 > d1:
            raise GoogleAdsHelperError("start_date phải nhỏ hơn hoặc bằng end_date.")
        s0, s1 = d0.isoformat(), d1.isoformat()
        return McpDateFilter(
            label=f"{s0}..{s1}",
            gaql_predicate=f"BETWEEN '{s0}' AND '{s1}'",
            start_date=s0,
            end_date=s1,
            is_custom=True,
        )
    dr = normalize_mcp_date_range(date_range)
    return McpDateFilter(label=dr, gaql_predicate=f"DURING {dr}", is_custom=False)


def resolve_mcp_auction_insight_date_filter(
    *,
    date_range: Optional[str] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
) -> McpDateFilter:
    return resolve_mcp_date_filter(
        date_range=date_range,
        start_date=start_date,
        end_date=end_date,
    )


def _optional_metric_rate(value: Any) -> Optional[float]:
    if value is None:
        return None
    try:
        return round(float(value), 6)
    except (TypeError, ValueError):
        return None


def _cpa_from_cost_and_conversions(cost: float, conversions: float) -> Optional[float]:
    if conversions <= 0:
        return None
    return round(float(cost) / float(conversions), 6)


def _currency_to_micros(amount: float) -> int:
    return int(round(float(amount) * 1_000_000))


def _resource_tail_id(resource_name: str) -> str:
    return str(resource_name or "").rsplit("/", 1)[-1]


def _proto_enum_name(value: Any) -> str:
    if value is None:
        return ""
    return str(getattr(value, "name", value) or "")


def _parse_keyword_match_type(client: GoogleAdsClient, raw: str) -> Any:
    name = (raw or "PHRASE").strip().upper()
    enum = client.enums.KeywordMatchTypeEnum
    value = getattr(enum, name, None)
    if value is None:
        raise GoogleAdsHelperError(f"match_type không hợp lệ: {raw!r}. Dùng EXACT, PHRASE hoặc BROAD.")
    return value


_SEARCH_BIDDING_STRATEGY_ALIASES: Dict[str, str] = {
    "MAXIMIZE_CLICKS": "MAXIMIZE_CLICKS",
    "MAX_CLICKS": "MAXIMIZE_CLICKS",
    "CLICKS": "MAXIMIZE_CLICKS",
    "MANUAL_CPC": "MANUAL_CPC",
    "CPC": "MANUAL_CPC",
    "MAXIMIZE_CONVERSIONS": "MAXIMIZE_CONVERSIONS",
    "MAX_CONVERSIONS": "MAXIMIZE_CONVERSIONS",
    "CONVERSIONS": "MAXIMIZE_CONVERSIONS",
    "TARGET_CPA": "TARGET_CPA",
    "TCPA": "TARGET_CPA",
}


def _normalize_search_bidding_strategy(raw: Optional[str]) -> str:
    key = (raw or "").strip().upper().replace("-", "_").replace(" ", "_")
    if not key:
        return ""
    norm = _SEARCH_BIDDING_STRATEGY_ALIASES.get(key)
    if not norm:
        raise GoogleAdsHelperError(
            f"bidding_strategy không hợp lệ: {raw!r}. "
            "Dùng MANUAL_CPC, MAXIMIZE_CLICKS, MAXIMIZE_CONVERSIONS hoặc TARGET_CPA."
        )
    return norm


def _resolve_search_bidding_strategy(
    bidding_strategy: Optional[str],
    *,
    target_cpa: Optional[float],
    default_cpc: Optional[float],
    max_cpc_ceiling: Optional[float],
) -> str:
    """
  Đặt chiến lược Search:
  - explicit bidding_strategy nếu có
  - else: target_cpa → TARGET_CPA; max_cpc_ceiling → MAXIMIZE_CLICKS;
    default_cpc → MANUAL_CPC; mặc định MAXIMIZE_CONVERSIONS
    """
    explicit = _normalize_search_bidding_strategy(bidding_strategy)
    if explicit:
        return explicit
    if target_cpa is not None and float(target_cpa) > 0:
        return "TARGET_CPA"
    if max_cpc_ceiling is not None and float(max_cpc_ceiling) > 0:
        return "MAXIMIZE_CLICKS"
    if default_cpc is not None and float(default_cpc) > 0:
        return "MANUAL_CPC"
    return "MAXIMIZE_CONVERSIONS"


def _apply_search_campaign_bidding(
    campaign: Any,
    client: GoogleAdsClient,
    strategy: str,
    *,
    target_cpa: Optional[float],
    max_cpc_ceiling: Optional[float],
) -> None:
    if strategy == "MANUAL_CPC":
        campaign.manual_cpc.enhanced_cpc_enabled = False
        return
    if strategy == "MAXIMIZE_CLICKS":
        # Google Ads API v23+: MAXIMIZE_CLICKS = TargetSpend (không còn field maximize_clicks).
        if max_cpc_ceiling is not None and float(max_cpc_ceiling) > 0:
            campaign.target_spend.cpc_bid_ceiling_micros = _currency_to_micros(float(max_cpc_ceiling))
        return
    if strategy == "TARGET_CPA":
        if target_cpa is None or float(target_cpa) <= 0:
            raise GoogleAdsHelperError("TARGET_CPA cần target_cpa > 0.")
        campaign.maximize_conversions.target_cpa_micros = _currency_to_micros(float(target_cpa))
        return
    # MAXIMIZE_CONVERSIONS
    campaign.maximize_conversions = client.get_type("MaximizeConversions")


def load_google_ads_client(
    yaml_path: str,
    *,
    default_login_customer_id: Optional[str] = None,
    api_version: str = "v23",
) -> GoogleAdsClient:
    """
    Loads Google Ads client configuration from a `google-ads.yaml` file (optional fallback if not using env JSON).
    - Ensure `login_customer_id` is set to your MCC customer ID so calls can access
      child accounts under your manager.
    """
    try:
        client = GoogleAdsClient.load_from_storage(path=yaml_path, version=api_version)
    except FileNotFoundError as e:
        raise GoogleAdsHelperError(
            f"Missing credentials file at '{yaml_path}'. Place 'google-ads.yaml' in the project root."
        ) from e
    except Exception as e:
        raise GoogleAdsHelperError(f"Failed to load Google Ads client: {e}") from e

    # Enforce/override login_customer_id when provided.
    # The python client uses this as the manager (MCC) context for child account calls.
    if default_login_customer_id:
        # Client stores config in an internal dict; setting attribute is supported.
        client.login_customer_id = str(default_login_customer_id)

    return client


def load_google_ads_client_from_dict(
    config_data: Dict[str, Any],
    *,
    api_version: str = "v23",
) -> GoogleAdsClient:
    """
    Loads Google Ads client configuration from an in-memory dict.
    Useful for multi-MCC setups where each MCC credentials live in env JSON.
    """
    try:
        return GoogleAdsClient.load_from_dict(config_data, version=api_version)
    except Exception as e:
        raise GoogleAdsHelperError(f"Failed to load Google Ads client from env config: {e}") from e


def normalize_google_ads_customer_id(raw: str) -> str:
    """
    Google Ads customer IDs are 10 digits. Accepts "240-746-9372", "2407469372",
    or labels with a parenthetical "(3787956462)".
    """
    s = (raw or "").strip()
    if not s:
        return ""
    last_paren_id = ""
    for m in re.finditer(r"\(([^)]*)\)", s):
        inner = "".join(ch for ch in m.group(1) if ch.isdigit())
        if len(inner) == 10:
            last_paren_id = inner
    if last_paren_id:
        return last_paren_id
    digits = "".join(ch for ch in s if ch.isdigit())
    if len(digits) == 10:
        return digits
    if len(digits) > 10:
        return digits[-10:]
    return digits


def read_login_customer_id_from_yaml(yaml_path: str) -> str:
    try:
        with open(yaml_path, "r", encoding="utf-8") as f:
            for line in f:
                stripped = line.strip()
                if not stripped or stripped.startswith("#"):
                    continue
                if stripped.startswith("login_customer_id"):
                    _, value = stripped.split(":", 1)
                    return normalize_google_ads_customer_id(value.strip().strip("'\""))
    except OSError:
        return ""
    return ""


def google_ads_shared_oauth_defaults_from_env() -> Dict[str, str]:
    """Optional env fallbacks merged into GOOGLE_ADS_MCC_CONFIGS JSON (shared block or per-MCC gaps)."""
    return {
        "developer_token": (os.getenv("GOOGLE_ADS_SHARED_DEVELOPER_TOKEN") or "").strip(),
        "client_id": (os.getenv("GOOGLE_ADS_SHARED_CLIENT_ID") or "").strip(),
        "client_secret": (os.getenv("GOOGLE_ADS_SHARED_CLIENT_SECRET") or "").strip(),
        "refresh_token": (os.getenv("GOOGLE_ADS_SHARED_REFRESH_TOKEN") or "").strip(),
    }


def load_google_ads_mcc_configs_from_env(
    shared_defaults: Optional[Dict[str, str]] = None,
) -> Dict[str, Dict[str, str]]:
    """
    Parse GOOGLE_ADS_MCC_CONFIGS (JSON). Supports:
    - flat map keyed by MCC id,
    - {"shared": {...}, "mccs": {...}},
    - {"mccs": {...}} only (production: one full credential set per MCC).
    """
    raw = (os.getenv("GOOGLE_ADS_MCC_CONFIGS") or "").strip()
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        return {}
    if not isinstance(parsed, dict):
        return {}
    if shared_defaults is None:
        shared = dict(google_ads_shared_oauth_defaults_from_env())
    else:
        shared = dict(shared_defaults)
    if isinstance(parsed.get("shared"), dict):
        for key in ("developer_token", "client_id", "client_secret", "refresh_token"):
            v = str(parsed["shared"].get(key, "")).strip()
            if v:
                shared[key] = v
    mcc_items: Dict[str, Any] = parsed
    if isinstance(parsed.get("mccs"), dict):
        mcc_items = parsed["mccs"]

    out: Dict[str, Dict[str, str]] = {}
    for raw_key, cfg in mcc_items.items():
        if not isinstance(cfg, dict):
            continue
        mcc_id = normalize_google_ads_customer_id(
            str(cfg.get("login_customer_id", "") or cfg.get("mcc_id", "") or raw_key)
        )
        if not mcc_id:
            continue
        out[mcc_id] = {
            "mcc_id": mcc_id,
            "label": str(cfg.get("label", "") or "").strip(),
            "developer_token": str(cfg.get("developer_token", "") or shared.get("developer_token", "")).strip(),
            "client_id": str(cfg.get("client_id", "") or shared.get("client_id", "")).strip(),
            "client_secret": str(cfg.get("client_secret", "") or shared.get("client_secret", "")).strip(),
            "refresh_token": str(cfg.get("refresh_token", "") or shared.get("refresh_token", "")).strip(),
        }
    return out


def mcc_google_ads_credentials_complete(cfg: Dict[str, str]) -> bool:
    required = ("developer_token", "client_id", "client_secret", "refresh_token", "mcc_id")
    return all(str(cfg.get(k, "")).strip() for k in required)


def build_google_ads_client_for_mcc_id(
    mcc_customer_id: str,
    mcc_configs: Dict[str, Dict[str, str]],
    *,
    yaml_path: str,
    yaml_default_login_customer_id: Optional[str] = None,
    api_version: str = "v23",
) -> GoogleAdsClient:
    """
    Prefer env `mcc_configs[mcc_id]` (full credentials per MCC).
    Else optional `google-ads.yaml` at yaml_path if the file exists (or bootstrap via GOOGLE_ADS_YAML_* on deploy).
    """
    mcc_id = normalize_google_ads_customer_id(mcc_customer_id)
    cfg = mcc_configs.get(mcc_id) if mcc_id else None
    if cfg and mcc_google_ads_credentials_complete(cfg):
        conf_dict: Dict[str, Any] = {
            "developer_token": cfg["developer_token"],
            "client_id": cfg["client_id"],
            "client_secret": cfg["client_secret"],
            "refresh_token": cfg["refresh_token"],
            "login_customer_id": mcc_id,
            "use_proto_plus": True,
        }
        return load_google_ads_client_from_dict(conf_dict, api_version=api_version)
    if yaml_path and os.path.isfile(yaml_path):
        return load_google_ads_client(
            yaml_path,
            default_login_customer_id=mcc_id or yaml_default_login_customer_id,
            api_version=api_version,
        )
    raise GoogleAdsHelperError(
        "Thiếu credential Google Ads: thêm MCC này vào GOOGLE_ADS_MCC_CONFIGS (đủ developer_token + OAuth), "
        "hoặc đặt file google-ads.yaml / biến GOOGLE_ADS_YAML_B64 hoặc GOOGLE_ADS_YAML_TEXT."
    )


def list_accessible_customer_ids(client: GoogleAdsClient) -> List[str]:
    """
    Google-supported pattern: `CustomerService.list_accessible_customers`.

    Returns numeric customer IDs for every Google Ads account the authenticated user can
    access. Resource names look like ``customers/1234567890``; we return only the ID part.
    """
    customer_service = client.get_service("CustomerService")
    try:
        resp = customer_service.list_accessible_customers()
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(
            f"Failed to list accessible customers:\n{_format_googleads_exception(ex)}"
        ) from ex

    out: List[str] = []
    for resource_name in resp.resource_names:
        # "customers/1234567890"
        prefix = "customers/"
        s = str(resource_name)
        if s.startswith(prefix):
            out.append(s[len(prefix) :])
        else:
            out.append(s)
    return sorted(set(out))


def get_customer_name(client: GoogleAdsClient, customer_id: str) -> str:
    """
    Fetches a single account descriptive name.

    GAQL notes:
    - `FROM customer` without date segments returns account info (non-metrics).
    """
    ga_service = client.get_service("GoogleAdsService")
    customer_id = str(customer_id).strip().replace("-", "")
    query = """
        SELECT
          customer.descriptive_name
        FROM customer
        LIMIT 1
    """.strip()
    try:
        resp = ga_service.search(customer_id=customer_id, query=query)
        for row in resp:
            return str(row.customer.descriptive_name or "")
        return ""
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(f"Failed to fetch customer name:\n{_format_googleads_exception(ex)}") from ex


def list_child_accounts_under_mcc(client: GoogleAdsClient, mcc_customer_id: str) -> List[ChildAccount]:
    """
    Lists client accounts in the hierarchy under an MCC (GAQL `customer_client`).

    GAQL notes:
    - `FROM customer_client` with `customer_id = <MCC_ID>` returns the tree under that manager.
    - `customer_client.level` is 0 for the manager row; we use `level >= 1` to skip it.
    """
    ga_service = client.get_service("GoogleAdsService")
    mcc_customer_id = str(mcc_customer_id).strip().replace("-", "")
    query = """
        SELECT
          customer_client.id,
          customer_client.descriptive_name,
          customer_client.manager,
          customer_client.status,
          customer_client.level
        FROM customer_client
        WHERE customer_client.level >= 1
    """.strip()

    out: List[ChildAccount] = []
    try:
        stream = ga_service.search_stream(customer_id=mcc_customer_id, query=query)
        for batch in stream:
            for r in batch.results:
                status_name = ""
                if r.customer_client.status:
                    status_name = r.customer_client.status.name
                out.append(
                    ChildAccount(
                        customer_id=str(r.customer_client.id),
                        customer_name=str(r.customer_client.descriptive_name or ""),
                        is_manager=bool(r.customer_client.manager),
                        level=int(r.customer_client.level or 0),
                        status=status_name,
                    )
                )
        out.sort(
            key=lambda x: (x.level, not x.is_manager, (x.customer_name or "").lower(), x.customer_id)
        )
        return out
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(f"Failed to list child accounts:\n{_format_googleads_exception(ex)}") from ex


def get_customer_metrics_for_date_range(
    client: GoogleAdsClient,
    customer_ids: Iterable[str],
    date_range: str = "YESTERDAY",
    *,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
) -> List[CustomerPeriodMetricsRow]:
    """Gộp metrics cấp tài khoản theo GAQL segments.date (DURING hoặc BETWEEN)."""
    df = resolve_mcp_date_filter(date_range=date_range, start_date=start_date, end_date=end_date)
    ga_service = client.get_service("GoogleAdsService")
    query = f"""
        SELECT
          customer.id,
          customer.descriptive_name,
          metrics.clicks,
          metrics.impressions,
          metrics.cost_micros,
          metrics.conversions
        FROM customer
        WHERE segments.date {df.gaql_predicate}
    """.strip()

    out: List[CustomerPeriodMetricsRow] = []
    for cid in customer_ids:
        cid = str(cid).strip().replace("-", "")
        if not cid:
            continue
        clicks = impressions = 0
        cost_micros = 0
        conversions = 0.0
        name = ""
        found = False
        try:
            stream = ga_service.search_stream(customer_id=cid, query=query)
            for batch in stream:
                for r in batch.results:
                    found = True
                    name = str(r.customer.descriptive_name or "")
                    clicks += int(r.metrics.clicks or 0)
                    impressions += int(r.metrics.impressions or 0)
                    cost_micros += int(r.metrics.cost_micros or 0)
                    conversions += float(r.metrics.conversions or 0.0)
            cost = cost_micros / 1_000_000.0
            if not found:
                out.append(
                    CustomerPeriodMetricsRow(
                        customer_id=cid,
                        customer_name="",
                        date_range=df.label,
                        clicks=0,
                        impressions=0,
                        cost=0.0,
                        conversions=0.0,
                        cpa=None,
                    )
                )
            else:
                out.append(
                    CustomerPeriodMetricsRow(
                        customer_id=str(cid),
                        customer_name=name,
                        date_range=df.label,
                        clicks=clicks,
                        impressions=impressions,
                        cost=float(cost),
                        conversions=float(conversions),
                        cpa=_cpa_from_cost_and_conversions(cost, conversions),
                    )
                )
        except GoogleAdsException as ex:
            raise GoogleAdsHelperError(f"Google Ads API error for customer {cid}:\n{_format_googleads_exception(ex)}") from ex
        except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
            raise GoogleAdsHelperError(f"Transport error for customer {cid}: {ex}") from ex
    return out


def get_campaign_metrics_for_date_range(
    client: GoogleAdsClient,
    customer_ids: Iterable[str],
    date_range: str = "YESTERDAY",
    *,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
) -> List[CampaignPeriodMetricsRow]:
    """Gộp metrics theo campaign đang bật (ENABLED) trong kỳ."""
    df = resolve_mcp_date_filter(date_range=date_range, start_date=start_date, end_date=end_date)
    ga_service = client.get_service("GoogleAdsService")
    query = f"""
        SELECT
          customer.id,
          customer.descriptive_name,
          campaign.id,
          campaign.name,
          metrics.clicks,
          metrics.impressions,
          metrics.cost_micros,
          metrics.conversions
        FROM campaign
        WHERE segments.date {df.gaql_predicate}
          AND campaign.status = ENABLED
    """.strip()

    out: List[CampaignPeriodMetricsRow] = []
    for cid in customer_ids:
        cid = str(cid).strip().replace("-", "")
        if not cid:
            continue
        acc: Dict[str, Dict[str, Any]] = {}
        try:
            stream = ga_service.search_stream(customer_id=cid, query=query)
            for batch in stream:
                for r in batch.results:
                    cap_id = str(r.campaign.id)
                    if cap_id not in acc:
                        acc[cap_id] = {
                            "customer_id": str(r.customer.id),
                            "customer_name": str(r.customer.descriptive_name or ""),
                            "campaign_name": str(r.campaign.name or ""),
                            "clicks": 0,
                            "impressions": 0,
                            "cost_micros": 0,
                            "conversions": 0.0,
                        }
                    a = acc[cap_id]
                    a["clicks"] += int(r.metrics.clicks or 0)
                    a["impressions"] += int(r.metrics.impressions or 0)
                    a["cost_micros"] += int(r.metrics.cost_micros or 0)
                    a["conversions"] += float(r.metrics.conversions or 0.0)
            for cap_id, a in acc.items():
                cost = a["cost_micros"] / 1_000_000.0
                conv = float(a["conversions"])
                out.append(
                    CampaignPeriodMetricsRow(
                        customer_id=a["customer_id"],
                        customer_name=a["customer_name"],
                        campaign_id=cap_id,
                        campaign_name=a["campaign_name"],
                        date_range=df.label,
                        clicks=int(a["clicks"]),
                        impressions=int(a["impressions"]),
                        cost=float(cost),
                        conversions=conv,
                        cpa=_cpa_from_cost_and_conversions(cost, conv),
                    )
                )
        except GoogleAdsException as ex:
            raise GoogleAdsHelperError(
                f"Google Ads API error for customer {cid}:\n{_format_googleads_exception(ex)}"
            ) from ex
        except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
            raise GoogleAdsHelperError(f"Transport error for customer {cid}: {ex}") from ex

    out.sort(
        key=lambda x: (
            (x.customer_name or "").lower(),
            (x.campaign_name or "").lower(),
            x.campaign_id,
        )
    )
    return out


def get_keyword_metrics_for_date_range(
    client: GoogleAdsClient,
    customer_ids: Iterable[str],
    date_range: str = "YESTERDAY",
    *,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
) -> List[KeywordPeriodMetricsRow]:
    """Gộp keyword_view theo kỳ; trả mọi keyword có dữ liệu (sắp xếp theo cost giảm dần)."""
    df = resolve_mcp_date_filter(date_range=date_range, start_date=start_date, end_date=end_date)

    ga_service = client.get_service("GoogleAdsService")
    query = f"""
        SELECT
          customer.id,
          customer.descriptive_name,
          campaign.id,
          campaign.name,
          ad_group.id,
          ad_group.name,
          ad_group_criterion.criterion_id,
          ad_group_criterion.keyword.text,
          ad_group_criterion.keyword.match_type,
          metrics.clicks,
          metrics.impressions,
          metrics.cost_micros,
          metrics.conversions
        FROM keyword_view
        WHERE segments.date {df.gaql_predicate}
    """.strip()

    out: List[KeywordPeriodMetricsRow] = []
    for cid in customer_ids:
        cid = str(cid).strip().replace("-", "")
        if not cid:
            continue
        acc: Dict[Tuple[str, str, str], Dict[str, Any]] = {}
        try:
            stream = ga_service.search_stream(customer_id=cid, query=query)
            for batch in stream:
                for r in batch.results:
                    cap_id = str(r.campaign.id)
                    ag_id = str(r.ad_group.id)
                    crit_id = str(r.ad_group_criterion.criterion_id)
                    key = (cap_id, ag_id, crit_id)
                    mt = ""
                    if r.ad_group_criterion.keyword.match_type:
                        mt = r.ad_group_criterion.keyword.match_type.name
                    if key not in acc:
                        acc[key] = {
                            "customer_id": str(r.customer.id),
                            "customer_name": str(r.customer.descriptive_name or ""),
                            "campaign_name": str(r.campaign.name or ""),
                            "ad_group_name": str(r.ad_group.name or ""),
                            "keyword_text": str(r.ad_group_criterion.keyword.text or ""),
                            "match_type": mt,
                            "clicks": 0,
                            "impressions": 0,
                            "cost_micros": 0,
                            "conversions": 0.0,
                        }
                    a = acc[key]
                    a["clicks"] += int(r.metrics.clicks or 0)
                    a["impressions"] += int(r.metrics.impressions or 0)
                    a["cost_micros"] += int(r.metrics.cost_micros or 0)
                    a["conversions"] += float(r.metrics.conversions or 0.0)
            ranked = sorted(acc.items(), key=lambda kv: kv[1]["cost_micros"], reverse=True)
            for (cap_id, ag_id, crit_id), a in ranked:
                cost = a["cost_micros"] / 1_000_000.0
                conv = float(a["conversions"])
                out.append(
                    KeywordPeriodMetricsRow(
                        customer_id=a["customer_id"],
                        customer_name=a["customer_name"],
                        campaign_id=cap_id,
                        campaign_name=a["campaign_name"],
                        ad_group_id=ag_id,
                        ad_group_name=a["ad_group_name"],
                        criterion_id=crit_id,
                        keyword_text=a["keyword_text"],
                        match_type=a["match_type"],
                        date_range=df.label,
                        clicks=int(a["clicks"]),
                        impressions=int(a["impressions"]),
                        cost=float(cost),
                        conversions=conv,
                        cpa=_cpa_from_cost_and_conversions(cost, conv),
                    )
                )
        except GoogleAdsException as ex:
            raise GoogleAdsHelperError(
                f"Google Ads API error for keyword_view customer {cid}:\n{_format_googleads_exception(ex)}"
            ) from ex
        except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
            raise GoogleAdsHelperError(f"Transport error for customer {cid}: {ex}") from ex

    out.sort(
        key=lambda x: (
            (x.customer_name or "").lower(),
            (x.campaign_name or "").lower(),
            (x.keyword_text or "").lower(),
        )
    )
    return out


def get_search_term_metrics_for_date_range(
    client: GoogleAdsClient,
    customer_ids: Iterable[str],
    date_range: str = "YESTERDAY",
    *,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
) -> List[SearchTermPeriodMetricsRow]:
    """Cụm từ tìm kiếm thực tế (search_term_view), gộp theo kỳ (sắp xếp theo cost giảm dần)."""
    df = resolve_mcp_date_filter(date_range=date_range, start_date=start_date, end_date=end_date)

    ga_service = client.get_service("GoogleAdsService")
    query = f"""
        SELECT
          customer.id,
          customer.descriptive_name,
          campaign.id,
          campaign.name,
          ad_group.id,
          ad_group.name,
          search_term_view.search_term,
          metrics.clicks,
          metrics.impressions,
          metrics.cost_micros,
          metrics.conversions
        FROM search_term_view
        WHERE segments.date {df.gaql_predicate}
    """.strip()

    out: List[SearchTermPeriodMetricsRow] = []
    for cid in customer_ids:
        cid = str(cid).strip().replace("-", "")
        if not cid:
            continue
        acc: Dict[Tuple[str, str, str], Dict[str, Any]] = {}
        try:
            stream = ga_service.search_stream(customer_id=cid, query=query)
            for batch in stream:
                for r in batch.results:
                    cap_id = str(r.campaign.id)
                    ag_id = str(r.ad_group.id)
                    term = str(r.search_term_view.search_term or "")
                    key = (cap_id, ag_id, term)
                    if key not in acc:
                        acc[key] = {
                            "customer_id": str(r.customer.id),
                            "customer_name": str(r.customer.descriptive_name or ""),
                            "campaign_name": str(r.campaign.name or ""),
                            "ad_group_name": str(r.ad_group.name or ""),
                            "clicks": 0,
                            "impressions": 0,
                            "cost_micros": 0,
                            "conversions": 0.0,
                        }
                    a = acc[key]
                    a["clicks"] += int(r.metrics.clicks or 0)
                    a["impressions"] += int(r.metrics.impressions or 0)
                    a["cost_micros"] += int(r.metrics.cost_micros or 0)
                    a["conversions"] += float(r.metrics.conversions or 0.0)
            ranked = sorted(acc.items(), key=lambda kv: kv[1]["cost_micros"], reverse=True)
            for (cap_id, ag_id, term), a in ranked:
                cost = a["cost_micros"] / 1_000_000.0
                conv = float(a["conversions"])
                out.append(
                    SearchTermPeriodMetricsRow(
                        customer_id=a["customer_id"],
                        customer_name=a["customer_name"],
                        campaign_id=cap_id,
                        campaign_name=a["campaign_name"],
                        ad_group_id=ag_id,
                        ad_group_name=a["ad_group_name"],
                        search_term=term,
                        date_range=df.label,
                        clicks=int(a["clicks"]),
                        impressions=int(a["impressions"]),
                        cost=float(cost),
                        conversions=conv,
                        cpa=_cpa_from_cost_and_conversions(cost, conv),
                    )
                )
        except GoogleAdsException as ex:
            raise GoogleAdsHelperError(
                f"Google Ads API error for search_term_view customer {cid}:\n{_format_googleads_exception(ex)}"
            ) from ex
        except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
            raise GoogleAdsHelperError(f"Transport error for customer {cid}: {ex}") from ex

    out.sort(
        key=lambda x: (
            (x.customer_name or "").lower(),
            (x.campaign_name or "").lower(),
            (x.search_term or "").lower(),
        )
    )
    return out


def _list_performance_max_campaigns(
    ga_service: Any,
    customer_id: str,
    *,
    campaign_id: Optional[str] = None,
) -> List[Tuple[str, str]]:
    cap_filter = ""
    if campaign_id:
        cap_filter = f"\n          AND campaign.id = {int(campaign_id)}"
    query = f"""
        SELECT
          campaign.id,
          campaign.name
        FROM campaign
        WHERE campaign.advertising_channel_type = 'PERFORMANCE_MAX'
          AND campaign.status = ENABLED{cap_filter}
        ORDER BY campaign.name
    """.strip()
    out: List[Tuple[str, str]] = []
    stream = ga_service.search_stream(customer_id=customer_id, query=query)
    for batch in stream:
        for r in batch.results:
            out.append((str(r.campaign.id), str(r.campaign.name or "")))
    return out


def _collect_pmax_search_term_insight_terms(
    ga_service: Any,
    customer_id: str,
    *,
    date_predicate: str,
    insight_resource: str,
    campaign_id: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """Lấy insight categories (bỏ id=0 vì Google không trả search_term cho id này)."""
    cap_filter = ""
    if campaign_id:
        cap_filter = f"\n          AND {insight_resource}.campaign_id = {int(campaign_id)}"
    query = f"""
        SELECT
          {insight_resource}.id,
          {insight_resource}.category_label,
          metrics.clicks,
          metrics.impressions,
          metrics.conversions
        FROM {insight_resource}
        WHERE segments.date {date_predicate}{cap_filter}
    """.strip()

    insights: List[Dict[str, Any]] = []
    seen: set[str] = set()
    stream = ga_service.search_stream(customer_id=customer_id, query=query)
    for batch in stream:
        for r in batch.results:
            insight = getattr(r, insight_resource)
            insight_id = str(insight.id)
            if insight_id == "0" or insight_id in seen:
                continue
            seen.add(insight_id)
            insights.append(
                {
                    "insight_id": insight_id,
                    "category_label": str(insight.category_label or ""),
                }
            )
    return insights


def _fetch_pmax_search_terms_for_insights(
    ga_service: Any,
    customer_id: str,
    *,
    date_predicate: str,
    insight_resource: str,
    insights: Iterable[Dict[str, Any]],
    campaign_id: Optional[str] = None,
) -> Dict[Tuple[str, str, str], Dict[str, Any]]:
    """Gộp search term theo (insight_id, subcategory, term)."""
    acc: Dict[Tuple[str, str, str], Dict[str, Any]] = {}
    for insight in insights:
        cap_filter = ""
        if campaign_id:
            cap_filter = f"\n          AND {insight_resource}.campaign_id = {int(campaign_id)}"
        term_query = f"""
            SELECT
              segments.search_subcategory,
              segments.search_term,
              metrics.clicks,
              metrics.impressions,
              metrics.conversions
            FROM {insight_resource}
            WHERE segments.date {date_predicate}
              AND {insight_resource}.id = {int(insight["insight_id"])}{cap_filter}
        """.strip()
        term_stream = ga_service.search_stream(customer_id=customer_id, query=term_query)
        for batch in term_stream:
            for r in batch.results:
                subcat = str(r.segments.search_subcategory or "")
                term = str(r.segments.search_term or "")
                if not term:
                    continue
                key = (insight["insight_id"], subcat, term)
                if key not in acc:
                    acc[key] = {
                        "insight_id": insight["insight_id"],
                        "category_label": insight["category_label"],
                        "search_subcategory": subcat,
                        "search_term": term,
                        "clicks": 0,
                        "impressions": 0,
                        "conversions": 0.0,
                    }
                a = acc[key]
                a["clicks"] += int(r.metrics.clicks or 0)
                a["impressions"] += int(r.metrics.impressions or 0)
                a["conversions"] += float(r.metrics.conversions or 0.0)
    return acc


def get_pmax_search_term_insights_for_date_range(
    client: GoogleAdsClient,
    customer_ids: Iterable[str],
    date_range: str = "LAST_7_DAYS",
    *,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    campaign_id: Optional[str] = None,
) -> List[PmaxSearchTermInsightRow]:
    """
    Search term insights cho Performance Max.

    Thử `campaign_search_term_insight` trước; nếu không có term (thường gặp khi chỉ có insight id=0),
    fallback sang `customer_search_term_insight` (cấp tài khoản — Google không luôn expose term theo campaign).
    """
    df = resolve_mcp_date_filter(date_range=date_range, start_date=start_date, end_date=end_date)
    ga_service = client.get_service("GoogleAdsService")
    out: List[PmaxSearchTermInsightRow] = []

    for cid in customer_ids:
        cid = str(cid).strip().replace("-", "")
        if not cid:
            continue
        try:
            campaigns = _list_performance_max_campaigns(
                ga_service, cid, campaign_id=campaign_id
            )
            if not campaigns:
                continue

            customer_name = ""
            campaign_rows_found = False
            for cap_id, cap_name in campaigns:
                insight_query = f"""
                    SELECT customer.descriptive_name
                    FROM campaign
                    WHERE campaign.id = {int(cap_id)}
                    LIMIT 1
                """.strip()
                for batch in ga_service.search_stream(customer_id=cid, query=insight_query):
                    for r in batch.results:
                        customer_name = str(r.customer.descriptive_name or "")

                insights = _collect_pmax_search_term_insight_terms(
                    ga_service,
                    cid,
                    date_predicate=df.gaql_predicate,
                    insight_resource="campaign_search_term_insight",
                    campaign_id=cap_id,
                )
                acc = _fetch_pmax_search_terms_for_insights(
                    ga_service,
                    cid,
                    date_predicate=df.gaql_predicate,
                    insight_resource="campaign_search_term_insight",
                    insights=insights,
                    campaign_id=cap_id,
                )
                if not acc:
                    continue
                campaign_rows_found = True
                ranked = sorted(acc.values(), key=lambda a: a["clicks"], reverse=True)
                for a in ranked:
                    out.append(
                        PmaxSearchTermInsightRow(
                            customer_id=cid,
                            customer_name=customer_name,
                            campaign_id=cap_id,
                            campaign_name=cap_name,
                            insight_id=a["insight_id"],
                            category_label=a["category_label"],
                            search_subcategory=a["search_subcategory"],
                            search_term=a["search_term"],
                            date_range=df.label,
                            clicks=int(a["clicks"]),
                            impressions=int(a["impressions"]),
                            cost=0.0,
                            conversions=float(a["conversions"]),
                            cpa=None,
                        )
                    )

            if campaign_rows_found:
                continue

            # Fallback: customer_search_term_insight (Google thường chỉ trả insight id=0 ở campaign level).
            fallback_cap_id = ""
            fallback_cap_name = ""
            if len(campaigns) == 1:
                fallback_cap_id, fallback_cap_name = campaigns[0]
            elif campaign_id and campaigns:
                fallback_cap_id, fallback_cap_name = campaigns[0]

            customer_insights = _collect_pmax_search_term_insight_terms(
                ga_service,
                cid,
                date_predicate=df.gaql_predicate,
                insight_resource="customer_search_term_insight",
            )
            acc = _fetch_pmax_search_terms_for_insights(
                ga_service,
                cid,
                date_predicate=df.gaql_predicate,
                insight_resource="customer_search_term_insight",
                insights=customer_insights,
            )
            ranked = sorted(acc.values(), key=lambda a: a["clicks"], reverse=True)
            for a in ranked:
                out.append(
                    PmaxSearchTermInsightRow(
                        customer_id=cid,
                        customer_name=customer_name,
                        campaign_id=fallback_cap_id,
                        campaign_name=fallback_cap_name,
                        insight_id=a["insight_id"],
                        category_label=a["category_label"],
                        search_subcategory=a["search_subcategory"],
                        search_term=a["search_term"],
                        date_range=df.label,
                        clicks=int(a["clicks"]),
                        impressions=int(a["impressions"]),
                        cost=0.0,
                        conversions=float(a["conversions"]),
                        cpa=None,
                    )
                )
        except GoogleAdsException as ex:
            raise GoogleAdsHelperError(
                f"Google Ads API error for campaign_search_term_insight customer {cid}:\n"
                f"{_format_googleads_exception(ex)}"
            ) from ex
        except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
            raise GoogleAdsHelperError(f"Transport error for customer {cid}: {ex}") from ex

    out.sort(
        key=lambda x: (
            (x.customer_name or "").lower(),
            (x.campaign_name or "").lower(),
            (x.category_label or "").lower(),
            (x.search_term or "").lower(),
        )
    )
    return out


def get_campaign_budget_metrics_for_date_range(
    client: GoogleAdsClient,
    customer_ids: Iterable[str],
    date_range: str = "YESTERDAY",
    *,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
) -> List[CampaignBudgetPeriodRow]:
    """Campaign + ngân sách ngày (amount_micros) + metrics gộp trong kỳ (CPA = cost / conv)."""
    df = resolve_mcp_date_filter(date_range=date_range, start_date=start_date, end_date=end_date)
    ga_service = client.get_service("GoogleAdsService")
    query = f"""
        SELECT
          customer.id,
          customer.descriptive_name,
          campaign.id,
          campaign.name,
          campaign.status,
          campaign.campaign_budget,
          campaign_budget.amount_micros,
          metrics.clicks,
          metrics.impressions,
          metrics.cost_micros,
          metrics.conversions
        FROM campaign
        WHERE segments.date {df.gaql_predicate}
          AND campaign.status = ENABLED
    """.strip()

    out: List[CampaignBudgetPeriodRow] = []
    for cid in customer_ids:
        cid = str(cid).strip().replace("-", "")
        if not cid:
            continue
        acc: Dict[str, Dict[str, Any]] = {}
        try:
            stream = ga_service.search_stream(customer_id=cid, query=query)
            for batch in stream:
                for r in batch.results:
                    cap_id = str(r.campaign.id)
                    st = r.campaign.status.name if r.campaign.status else ""
                    budget_micros = int(r.campaign_budget.amount_micros or 0)
                    if cap_id not in acc:
                        acc[cap_id] = {
                            "customer_id": str(r.customer.id),
                            "customer_name": str(r.customer.descriptive_name or ""),
                            "campaign_name": str(r.campaign.name or ""),
                            "status": st,
                            "budget_micros_max": budget_micros,
                            "clicks": 0,
                            "impressions": 0,
                            "cost_micros": 0,
                            "conversions": 0.0,
                        }
                    a = acc[cap_id]
                    a["clicks"] += int(r.metrics.clicks or 0)
                    a["impressions"] += int(r.metrics.impressions or 0)
                    a["cost_micros"] += int(r.metrics.cost_micros or 0)
                    a["conversions"] += float(r.metrics.conversions or 0.0)
                    if budget_micros > int(a["budget_micros_max"]):
                        a["budget_micros_max"] = budget_micros
            for cap_id, a in acc.items():
                cost = a["cost_micros"] / 1_000_000.0
                conv = float(a["conversions"])
                daily_budget = int(a["budget_micros_max"]) / 1_000_000.0
                out.append(
                    CampaignBudgetPeriodRow(
                        customer_id=a["customer_id"],
                        customer_name=a["customer_name"],
                        campaign_id=cap_id,
                        campaign_name=a["campaign_name"],
                        status=str(a["status"]),
                        date_range=df.label,
                        daily_budget=float(daily_budget),
                        clicks=int(a["clicks"]),
                        impressions=int(a["impressions"]),
                        cost=float(cost),
                        conversions=conv,
                        cpa=_cpa_from_cost_and_conversions(cost, conv),
                    )
                )
        except GoogleAdsException as ex:
            raise GoogleAdsHelperError(
                f"Google Ads API error (campaign budget metrics) for customer {cid}:\n{_format_googleads_exception(ex)}"
            ) from ex
        except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
            raise GoogleAdsHelperError(f"Transport error for customer {cid}: {ex}") from ex

    out.sort(
        key=lambda x: (
            (x.customer_name or "").lower(),
            (x.campaign_name or "").lower(),
            x.campaign_id,
        )
    )
    return out


def list_negative_keywords_for_customer(
    client: GoogleAdsClient,
    customer_ids: Iterable[str],
) -> List[NegativeKeywordRow]:
    """
    Danh sách từ khóa phủ định hiện tại (campaign + ad group).
    Không dùng segments.date — cấu hình hiện hành.
    """
    ga_service = client.get_service("GoogleAdsService")
    q_ag = """
        SELECT
          customer.id,
          campaign.id,
          campaign.name,
          ad_group.id,
          ad_group.name,
          ad_group_criterion.criterion_id,
          ad_group_criterion.keyword.text,
          ad_group_criterion.keyword.match_type
        FROM ad_group_criterion
        WHERE ad_group_criterion.type = KEYWORD
          AND ad_group_criterion.negative = TRUE
    """.strip()
    q_c = """
        SELECT
          customer.id,
          campaign.id,
          campaign.name,
          campaign_criterion.criterion_id,
          campaign_criterion.keyword.text,
          campaign_criterion.keyword.match_type
        FROM campaign_criterion
        WHERE campaign_criterion.type = KEYWORD
          AND campaign_criterion.negative = TRUE
    """.strip()

    out: List[NegativeKeywordRow] = []
    for cid in customer_ids:
        cid = str(cid).strip().replace("-", "")
        if not cid:
            continue
        try:
            stream = ga_service.search_stream(customer_id=cid, query=q_ag)
            for batch in stream:
                for r in batch.results:
                    out.append(
                        NegativeKeywordRow(
                            level="ad_group",
                            customer_id=str(r.customer.id),
                            campaign_id=str(r.campaign.id),
                            campaign_name=str(r.campaign.name or ""),
                            ad_group_id=str(r.ad_group.id),
                            ad_group_name=str(r.ad_group.name or ""),
                            criterion_id=str(r.ad_group_criterion.criterion_id),
                            keyword_text=str(r.ad_group_criterion.keyword.text or ""),
                            match_type=_proto_enum_name(getattr(r.ad_group_criterion.keyword, "match_type", None)),
                        )
                    )
            stream2 = ga_service.search_stream(customer_id=cid, query=q_c)
            for batch in stream2:
                for r in batch.results:
                    out.append(
                        NegativeKeywordRow(
                            level="campaign",
                            customer_id=str(r.customer.id),
                            campaign_id=str(r.campaign.id),
                            campaign_name=str(r.campaign.name or ""),
                            ad_group_id="",
                            ad_group_name="",
                            criterion_id=str(r.campaign_criterion.criterion_id),
                            keyword_text=str(r.campaign_criterion.keyword.text or ""),
                            match_type=_proto_enum_name(getattr(r.campaign_criterion.keyword, "match_type", None)),
                        )
                    )
        except GoogleAdsException as ex:
            raise GoogleAdsHelperError(
                f"Google Ads API error listing negative keywords for {cid}:\n{_format_googleads_exception(ex)}"
            ) from ex
        except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
            raise GoogleAdsHelperError(f"Transport error for customer {cid}: {ex}") from ex

    out.sort(
        key=lambda x: (
            x.level,
            (x.campaign_name or "").lower(),
            (x.ad_group_name or "").lower(),
            (x.keyword_text or "").lower(),
        )
    )
    return out


def add_negative_keywords(
    client: GoogleAdsClient,
    customer_id: str,
    *,
    level: str,
    campaign_id: str,
    keywords: Iterable[Dict[str, str]],
    ad_group_id: Optional[str] = None,
) -> AddNegativeKeywordsResult:
    """Thêm từ khóa phủ định cấp campaign hoặc ad group."""
    cid = normalize_google_ads_customer_id(customer_id)
    cap_id = str(campaign_id or "").strip().replace("-", "")
    if not cid or not cap_id.isdigit():
        raise GoogleAdsHelperError("customer_id và campaign_id hợp lệ là bắt buộc.")

    lvl = (level or "").strip().lower()
    if lvl not in ("campaign", "ad_group"):
        raise GoogleAdsHelperError("level phải là 'campaign' hoặc 'ad_group'.")

    ag_id = str(ad_group_id or "").strip().replace("-", "")
    if lvl == "ad_group" and not ag_id.isdigit():
        raise GoogleAdsHelperError("ad_group_id bắt buộc khi level=ad_group.")

    kw_specs: List[Dict[str, str]] = []
    for item in keywords:
        if not isinstance(item, dict):
            continue
        text = str(item.get("text", "") or "").strip()
        if text:
            kw_specs.append({"text": text, "match_type": str(item.get("match_type", "PHRASE") or "PHRASE")})
    if not kw_specs:
        raise GoogleAdsHelperError("Cần ít nhất một keyword (mảng {text, match_type}).")

    campaign_service = client.get_service("CampaignService")
    ad_group_service = client.get_service("AdGroupService")
    campaign_resource = campaign_service.campaign_path(cid, cap_id)

    resource_names: List[str] = []
    try:
        if lvl == "campaign":
            campaign_criterion_service = client.get_service("CampaignCriterionService")
            ops = []
            for spec in kw_specs:
                op = client.get_type("CampaignCriterionOperation")
                crit = op.create
                crit.campaign = campaign_resource
                crit.negative = True
                crit.keyword.text = spec["text"]
                crit.keyword.match_type = _parse_keyword_match_type(client, spec["match_type"])
                ops.append(op)
            resp = campaign_criterion_service.mutate_campaign_criteria(customer_id=cid, operations=ops)
            resource_names = [r.resource_name for r in resp.results]
        else:
            ad_group_criterion_service = client.get_service("AdGroupCriterionService")
            ad_group_resource = ad_group_service.ad_group_path(cid, ag_id)
            ops = []
            for spec in kw_specs:
                op = client.get_type("AdGroupCriterionOperation")
                crit = op.create
                crit.ad_group = ad_group_resource
                crit.negative = True
                crit.keyword.text = spec["text"]
                crit.keyword.match_type = _parse_keyword_match_type(client, spec["match_type"])
                ops.append(op)
            resp = ad_group_criterion_service.mutate_ad_group_criteria(customer_id=cid, operations=ops)
            resource_names = [r.resource_name for r in resp.results]
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(
            f"Google Ads API error adding negative keywords:\n{_format_googleads_exception(ex)}"
        ) from ex
    except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
        raise GoogleAdsHelperError(f"Transport error for customer {cid}: {ex}") from ex

    return AddNegativeKeywordsResult(
        customer_id=cid,
        level=lvl,
        campaign_id=cap_id,
        ad_group_id=ag_id if lvl == "ad_group" else "",
        added_count=len(resource_names),
        resource_names=tuple(resource_names),
    )


def parse_structured_snippet_specs(
    raw: Optional[Iterable[Any]],
    *,
    prefer_locale: str = "vi",
) -> List[Dict[str, Any]]:
    """
    Chuẩn hóa danh sách Structured Snippet.
    Mỗi phần tử: {header, values: [str,...]} — values 3–10 mục, mỗi mục 1–25 ký tự.
    """
    out: List[Dict[str, Any]] = []
    for item in raw or []:
        if not isinstance(item, dict):
            continue
        header_raw = str(
            item.get("header", "") or item.get("header_type", "") or item.get("type", "") or ""
        ).strip()
        if not header_raw:
            continue
        values_raw = item.get("values") or item.get("value") or item.get("snippets") or []
        if isinstance(values_raw, str):
            values_raw = [p.strip() for p in values_raw.replace("\n", ",").split(",") if p.strip()]
        values: List[str] = []
        for v in values_raw:
            text = str(v or "").strip()
            if not text:
                continue
            if len(text) > 25:
                raise GoogleAdsHelperError(
                    f"Giá trị Structured Snippet vượt 25 ký tự: {text!r} ({len(text)} ký tự)."
                )
            values.append(text)
        if len(values) < 3:
            raise GoogleAdsHelperError(
                f"Structured Snippet header={header_raw!r} cần ít nhất 3 giá trị (hiện {len(values)})."
            )
        if len(values) > 10:
            values = values[:10]
        header = normalize_structured_snippet_header(header_raw, prefer_locale=prefer_locale)
        out.append({"header": header, "values": values})
    return out


def add_campaign_extensions(
    client: GoogleAdsClient,
    customer_id: str,
    campaign_id: str = "",
    *,
    level: str = "campaign",
    ad_group_id: Optional[str] = None,
    sitelinks: Optional[Iterable[Dict[str, str]]] = None,
    callouts: Optional[Iterable[str]] = None,
    structured_snippets: Optional[Iterable[Dict[str, Any]]] = None,
    phone_number: str = "",
    phone_country_code: str = "VN",
    snippet_locale: str = "vi",
) -> AddCampaignExtensionsResult:
    """
    Gắn extension text: Sitelink, Callout, Call, Structured Snippet.
    level: customer | campaign | ad_group
    - customer: CustomerAsset (toàn tài khoản)
    - campaign: CampaignAsset (cần campaign_id)
    - ad_group: AdGroupAsset (cần ad_group_id; campaign_id tuỳ chọn)

    structured_snippets: [{header: \"Dịch vụ\"|\"Service catalog\"|..., values: [str, ...]}]
    — mỗi snippet cần 3–10 values, mỗi value ≤ 25 ký tự.
    """
    cid = normalize_google_ads_customer_id(customer_id)
    if not cid:
        raise GoogleAdsHelperError("customer_id hợp lệ là bắt buộc.")

    lvl = (level or "campaign").strip().lower().replace("-", "_")
    if lvl in ("account", "customer_level"):
        lvl = "customer"
    if lvl not in ("customer", "campaign", "ad_group"):
        raise GoogleAdsHelperError("level phải là customer, campaign hoặc ad_group.")

    cap_id = str(campaign_id or "").strip().replace("-", "")
    ag_id = str(ad_group_id or "").strip().replace("-", "")
    if lvl == "campaign" and not cap_id.isdigit():
        raise GoogleAdsHelperError("campaign_id bắt buộc khi level=campaign.")
    if lvl == "ad_group" and not ag_id.isdigit():
        raise GoogleAdsHelperError("ad_group_id bắt buộc khi level=ad_group.")

    sitelink_specs: List[Dict[str, str]] = []
    for item in sitelinks or []:
        if not isinstance(item, dict):
            continue
        link_text = str(item.get("link_text", "") or item.get("text", "") or "").strip()
        final_url = str(item.get("final_url", "") or item.get("url", "") or "").strip()
        if link_text and final_url:
            sitelink_specs.append(
                {
                    "link_text": link_text,
                    "final_url": final_url,
                    "description1": str(item.get("description1", "") or "").strip(),
                    "description2": str(item.get("description2", "") or "").strip(),
                }
            )

    callout_texts = [str(x).strip() for x in (callouts or []) if str(x).strip()]
    snippet_specs = parse_structured_snippet_specs(
        structured_snippets, prefer_locale=snippet_locale or "vi"
    )
    phone = str(phone_number or "").strip()
    country = str(phone_country_code or "VN").strip().upper() or "VN"

    if not sitelink_specs and not callout_texts and not snippet_specs and not phone:
        raise GoogleAdsHelperError(
            "Cần ít nhất một trong: sitelinks, callouts, structured_snippets, phone_number."
        )

    asset_service = client.get_service("AssetService")
    field_enum = client.enums.AssetFieldTypeEnum
    asset_resource_names: List[str] = []
    link_resource_names: List[str] = []

    campaign_resource = ""
    ad_group_resource = ""
    if lvl == "campaign":
        campaign_service = client.get_service("CampaignService")
        campaign_resource = campaign_service.campaign_path(cid, cap_id)
        link_service = client.get_service("CampaignAssetService")
    elif lvl == "ad_group":
        ad_group_service = client.get_service("AdGroupService")
        ad_group_resource = ad_group_service.ad_group_path(cid, ag_id)
        link_service = client.get_service("AdGroupAssetService")
        if not cap_id:
            # Resolve campaign_id for response metadata
            try:
                cap_id = _ad_group_campaign_id(client, cid, ag_id)
            except GoogleAdsHelperError:
                cap_id = ""
    else:
        link_service = client.get_service("CustomerAssetService")

    def _link_asset(asset_rn: str, field_type: Any) -> None:
        if lvl == "campaign":
            op = client.get_type("CampaignAssetOperation")
            row = op.create
            row.campaign = campaign_resource
            row.asset = asset_rn
            row.field_type = field_type
            resp = link_service.mutate_campaign_assets(customer_id=cid, operations=[op])
        elif lvl == "ad_group":
            op = client.get_type("AdGroupAssetOperation")
            row = op.create
            row.ad_group = ad_group_resource
            row.asset = asset_rn
            row.field_type = field_type
            resp = link_service.mutate_ad_group_assets(customer_id=cid, operations=[op])
        else:
            op = client.get_type("CustomerAssetOperation")
            row = op.create
            row.asset = asset_rn
            row.field_type = field_type
            resp = link_service.mutate_customer_assets(customer_id=cid, operations=[op])
        link_resource_names.append(resp.results[0].resource_name)

    try:
        for spec in sitelink_specs:
            op = client.get_type("AssetOperation")
            asset = op.create
            asset.final_urls.append(spec["final_url"])
            sl = asset.sitelink_asset
            sl.link_text = spec["link_text"][:25]
            if spec["description1"]:
                sl.description1 = spec["description1"][:35]
            if spec["description2"]:
                sl.description2 = spec["description2"][:35]
            resp = asset_service.mutate_assets(customer_id=cid, operations=[op])
            asset_rn = resp.results[0].resource_name
            asset_resource_names.append(asset_rn)
            _link_asset(asset_rn, field_enum.SITELINK)

        for text in callout_texts[:20]:
            op = client.get_type("AssetOperation")
            asset = op.create
            asset.callout_asset.callout_text = text[:25]
            resp = asset_service.mutate_assets(customer_id=cid, operations=[op])
            asset_rn = resp.results[0].resource_name
            asset_resource_names.append(asset_rn)
            _link_asset(asset_rn, field_enum.CALLOUT)

        for spec in snippet_specs:
            op = client.get_type("AssetOperation")
            asset = op.create
            sn = asset.structured_snippet_asset
            sn.header = spec["header"]
            for value in spec["values"]:
                sn.values.append(value)
            resp = asset_service.mutate_assets(customer_id=cid, operations=[op])
            asset_rn = resp.results[0].resource_name
            asset_resource_names.append(asset_rn)
            _link_asset(asset_rn, field_enum.STRUCTURED_SNIPPET)

        call_added = False
        if phone:
            op = client.get_type("AssetOperation")
            asset = op.create
            asset.call_asset.phone_number = phone
            asset.call_asset.country_code = country
            resp = asset_service.mutate_assets(customer_id=cid, operations=[op])
            asset_rn = resp.results[0].resource_name
            asset_resource_names.append(asset_rn)
            _link_asset(asset_rn, field_enum.CALL)
            call_added = True
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(
            f"Google Ads API error adding extensions (level={lvl}):\n{_format_googleads_exception(ex)}"
        ) from ex
    except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
        raise GoogleAdsHelperError(f"Transport error for customer {cid}: {ex}") from ex

    link_tuple = tuple(link_resource_names)
    return AddCampaignExtensionsResult(
        customer_id=cid,
        level=lvl,
        campaign_id=cap_id if cap_id.isdigit() else "",
        ad_group_id=ag_id if ag_id.isdigit() else "",
        sitelink_count=len(sitelink_specs),
        callout_count=len(callout_texts[:20]),
        structured_snippet_count=len(snippet_specs),
        call_added=call_added,
        asset_resource_names=tuple(asset_resource_names),
        asset_link_resource_names=link_tuple,
        campaign_asset_resource_names=link_tuple,
    )


_ALLOWED_EXTENSION_FIELD_TYPES = ("SITELINK", "CALLOUT", "STRUCTURED_SNIPPET", "CALL")


def remove_extensions(
    client: GoogleAdsClient,
    customer_id: str,
    *,
    level: str = "campaign",
    campaign_id: str = "",
    ad_group_id: str = "",
    asset_types: Optional[Iterable[str]] = None,
    resource_names: Optional[Iterable[str]] = None,
) -> RemoveExtensionsResult:
    """
    Xóa asset extension links (CustomerAsset / CampaignAsset / AdGroupAsset).
    An toàn bắt buộc: phải truyền ít nhất asset_types (vd ['SITELINK','CALLOUT','STRUCTURED_SNIPPET'])
    hoặc resource_names cụ thể (không tự xóa hết toàn bộ tài khoản để bảo vệ Call Asset).
    """
    cid = normalize_google_ads_customer_id(customer_id)
    if not cid:
        raise GoogleAdsHelperError("customer_id là bắt buộc.")

    lvl = (level or "campaign").strip().lower()
    if lvl in ("account", "customer"):
        lvl = "customer"
    elif lvl in ("adgroup", "ad_group"):
        lvl = "ad_group"
    elif lvl != "campaign":
        raise GoogleAdsHelperError("level phải là 'customer', 'campaign' hoặc 'ad_group'.")

    cap_id = str(campaign_id or "").strip().replace("-", "")
    ag_id = str(ad_group_id or "").strip().replace("-", "")
    if lvl == "campaign" and not cap_id.isdigit():
        raise GoogleAdsHelperError("level='campaign' yêu cầu campaign_id hợp lệ.")
    if lvl == "ad_group" and not ag_id.isdigit():
        raise GoogleAdsHelperError("level='ad_group' yêu cầu ad_group_id hợp lệ.")

    explicit_rns = [str(x).strip() for x in (resource_names or []) if str(x).strip()]
    normalized_types: List[str] = []
    for t in asset_types or []:
        t_norm = str(t or "").strip().upper().replace("-", "_").replace(" ", "_")
        if not t_norm:
            continue
        if t_norm in ("SITELINKS",):
            t_norm = "SITELINK"
        elif t_norm in ("CALLOUTS",):
            t_norm = "CALLOUT"
        elif t_norm in ("STRUCTURED_SNIPPETS", "SNIPPET", "SNIPPETS"):
            t_norm = "STRUCTURED_SNIPPET"
        elif t_norm in ("PHONE", "CALL_ASSET"):
            t_norm = "CALL"
        if t_norm not in _ALLOWED_EXTENSION_FIELD_TYPES:
            raise GoogleAdsHelperError(
                f"asset_type không hợp lệ: {t!r}. Hỗ trợ: {', '.join(_ALLOWED_EXTENSION_FIELD_TYPES)}."
            )
        if t_norm not in normalized_types:
            normalized_types.append(t_norm)

    if not explicit_rns and not normalized_types:
        raise GoogleAdsHelperError(
            "Cần truyền ít nhất asset_types (vd SITELINK, CALLOUT, STRUCTURED_SNIPPET) "
            "hoặc resource_names để tránh xóa nhầm toàn bộ tiện ích (như Call Asset)."
        )

    ga_service = client.get_service("GoogleAdsService")
    to_remove: List[Tuple[str, str]] = []
    seen_rns: set[str] = set()

    for rn in explicit_rns:
        if rn in seen_rns:
            continue
        seen_rns.add(rn)
        inferred_type = rn.rsplit("~", 1)[-1].upper() if "~" in rn else "UNKNOWN"
        to_remove.append((rn, inferred_type))

    if normalized_types:
        types_in_sql = ", ".join(normalized_types)
        if lvl == "customer":
            q = (
                "SELECT customer_asset.resource_name, customer_asset.field_type "
                "FROM customer_asset "
                f"WHERE customer_asset.field_type IN ({types_in_sql}) "
                "AND customer_asset.status != REMOVED"
            )
        elif lvl == "campaign":
            q = (
                "SELECT campaign.id, campaign_asset.resource_name, campaign_asset.field_type "
                "FROM campaign_asset "
                f"WHERE campaign.id = {cap_id} "
                f"AND campaign_asset.field_type IN ({types_in_sql}) "
                "AND campaign_asset.status != REMOVED"
            )
        else:
            q = (
                "SELECT ad_group.id, ad_group_asset.resource_name, ad_group_asset.field_type "
                "FROM ad_group_asset "
                f"WHERE ad_group.id = {ag_id} "
                f"AND ad_group_asset.field_type IN ({types_in_sql}) "
                "AND ad_group_asset.status != REMOVED"
            )
        try:
            for row in ga_service.search(customer_id=cid, query=q):
                obj = (
                    row.customer_asset
                    if lvl == "customer"
                    else (row.campaign_asset if lvl == "campaign" else row.ad_group_asset)
                )
                rn = str(getattr(obj, "resource_name", "") or "")
                ft = _proto_enum_name(getattr(obj, "field_type", None)) or "UNKNOWN"
                if rn and rn not in seen_rns:
                    seen_rns.add(rn)
                    to_remove.append((rn, ft))
        except GoogleAdsException as ex:
            raise GoogleAdsHelperError(
                f"Google Ads API error querying extensions (level={lvl}):\n{_format_googleads_exception(ex)}"
            ) from ex
        except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
            raise GoogleAdsHelperError(f"Transport error for customer {cid}: {ex}") from ex

    if not to_remove:
        return RemoveExtensionsResult(
            customer_id=cid,
            level=lvl,
            campaign_id=cap_id if cap_id.isdigit() else "",
            ad_group_id=ag_id if ag_id.isdigit() else "",
            removed_count=0,
            removed_resource_names=(),
            by_field_type={},
        )

    removed_rns: List[str] = []
    by_field_type: Dict[str, int] = {}
    try:
        if lvl == "customer":
            svc = client.get_service("CustomerAssetService")
            ops = []
            for rn, ft in to_remove:
                op = client.get_type("CustomerAssetOperation")
                op.remove = rn
                ops.append(op)
                by_field_type[ft] = by_field_type.get(ft, 0) + 1
            resp = svc.mutate_customer_assets(customer_id=cid, operations=ops)
            removed_rns = [r.resource_name for r in resp.results] or [rn for rn, _ in to_remove]
        elif lvl == "campaign":
            svc = client.get_service("CampaignAssetService")
            ops = []
            for rn, ft in to_remove:
                op = client.get_type("CampaignAssetOperation")
                op.remove = rn
                ops.append(op)
                by_field_type[ft] = by_field_type.get(ft, 0) + 1
            resp = svc.mutate_campaign_assets(customer_id=cid, operations=ops)
            removed_rns = [r.resource_name for r in resp.results] or [rn for rn, _ in to_remove]
        else:
            svc = client.get_service("AdGroupAssetService")
            ops = []
            for rn, ft in to_remove:
                op = client.get_type("AdGroupAssetOperation")
                op.remove = rn
                ops.append(op)
                by_field_type[ft] = by_field_type.get(ft, 0) + 1
            resp = svc.mutate_ad_group_assets(customer_id=cid, operations=ops)
            removed_rns = [r.resource_name for r in resp.results] or [rn for rn, _ in to_remove]
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(
            f"Google Ads API error removing extensions (level={lvl}):\n{_format_googleads_exception(ex)}"
        ) from ex
    except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
        raise GoogleAdsHelperError(f"Transport error for customer {cid}: {ex}") from ex

    return RemoveExtensionsResult(
        customer_id=cid,
        level=lvl,
        campaign_id=cap_id if cap_id.isdigit() else "",
        ad_group_id=ag_id if ag_id.isdigit() else "",
        removed_count=len(removed_rns),
        removed_resource_names=tuple(removed_rns),
        by_field_type=by_field_type,
    )


def _campaign_is_manual_cpc(client: GoogleAdsClient, customer_id: str, campaign_id: str) -> bool:
    ga_service = client.get_service("GoogleAdsService")
    query = f"""
        SELECT campaign.id, campaign.bidding_strategy_type
        FROM campaign
        WHERE campaign.id = {campaign_id}
          AND campaign.status != REMOVED
        LIMIT 1
    """.strip()
    try:
        rows = list(ga_service.search(customer_id=customer_id, query=query))
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(
            f"Không đọc được campaign {campaign_id}:\n{_format_googleads_exception(ex)}"
        ) from ex
    if not rows:
        raise GoogleAdsHelperError(f"Không tìm thấy campaign {campaign_id}.")
    bst = _proto_enum_name(getattr(rows[0].campaign, "bidding_strategy_type", None))
    return bst in ("MANUAL_CPC", "ENHANCED_CPC")


def add_search_ad_group_to_campaign(
    client: GoogleAdsClient,
    customer_id: str,
    campaign_id: str,
    *,
    ad_group_name: str,
    final_url: str,
    headlines: Iterable[Any],
    descriptions: Iterable[Any],
    keywords: Iterable[Dict[str, str]],
    default_cpc: Optional[float] = None,
    enable_ad_group: bool = True,
    pin_headline_count: int = 0,
    path1: Optional[str] = None,
    path2: Optional[str] = None,
) -> AddAdGroupResult:
    """
    Thêm ad group Search (+ keywords + RSA) vào campaign Search đã có.
    default_cpc chỉ áp dụng khi campaign đang dùng MANUAL_CPC; campaign auto-bid thì bỏ qua.
    """
    cid = normalize_google_ads_customer_id(customer_id)
    cap_id = str(campaign_id or "").strip().replace("-", "")
    if not cid or not cap_id.isdigit():
        raise GoogleAdsHelperError("customer_id và campaign_id hợp lệ là bắt buộc.")

    name = (ad_group_name or "").strip()
    if not name:
        raise GoogleAdsHelperError("ad_group_name là bắt buộc.")

    url = (final_url or "").strip()
    if not url:
        raise GoogleAdsHelperError("final_url là bắt buộc.")

    hlist = _normalize_rsa_items(headlines)
    dlist = _normalize_rsa_items(descriptions)
    if len(hlist) < 3:
        raise GoogleAdsHelperError("Cần ít nhất 3 headlines cho Responsive Search Ad.")
    if len(dlist) < 2:
        raise GoogleAdsHelperError("Cần ít nhất 2 descriptions cho Responsive Search Ad.")

    kw_specs: List[Dict[str, str]] = []
    for item in keywords:
        if not isinstance(item, dict):
            continue
        text = str(item.get("text", "") or "").strip()
        if text:
            kw_specs.append({"text": text, "match_type": str(item.get("match_type", "PHRASE") or "PHRASE")})
    if not kw_specs:
        raise GoogleAdsHelperError("Cần ít nhất một keyword (mảng {text, match_type}).")

    ga_service = client.get_service("GoogleAdsService")
    meta_query = f"""
        SELECT campaign.id, campaign.name, campaign.advertising_channel_type
        FROM campaign
        WHERE campaign.id = {cap_id}
          AND campaign.status != REMOVED
        LIMIT 1
    """.strip()
    try:
        meta_rows = list(ga_service.search(customer_id=cid, query=meta_query))
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(
            f"Không đọc được campaign {cap_id}:\n{_format_googleads_exception(ex)}"
        ) from ex
    if not meta_rows:
        raise GoogleAdsHelperError(f"Không tìm thấy campaign {cap_id}.")
    cap = meta_rows[0].campaign
    channel = _proto_enum_name(getattr(cap, "advertising_channel_type", None))
    if channel != "SEARCH":
        raise GoogleAdsHelperError(
            f"Campaign {cap_id} không phải Search (advertising_channel_type={channel or 'UNKNOWN'})."
        )
    campaign_name = str(cap.name or "")

    campaign_service = client.get_service("CampaignService")
    ad_group_service = client.get_service("AdGroupService")
    ad_group_criterion_service = client.get_service("AdGroupCriterionService")
    ad_group_ad_service = client.get_service("AdGroupAdService")
    campaign_resource = campaign_service.campaign_path(cid, cap_id)

    use_manual_bids = _campaign_is_manual_cpc(client, cid, cap_id)
    if default_cpc is not None and float(default_cpc) > 0 and not use_manual_bids:
        raise GoogleAdsHelperError(
            "Campaign không dùng MANUAL_CPC — bỏ default_cpc (campaign auto-bid sẽ tự giá thầu)."
        )

    status_enum = client.enums.AdGroupStatusEnum
    ag_status = status_enum.ENABLED if enable_ad_group else status_enum.PAUSED

    try:
        ad_group_op = client.get_type("AdGroupOperation")
        ag = ad_group_op.create
        ag.name = name
        ag.campaign = campaign_resource
        ag.status = ag_status
        ag.type_ = client.enums.AdGroupTypeEnum.SEARCH_STANDARD
        if use_manual_bids and default_cpc is not None and float(default_cpc) > 0:
            ag.cpc_bid_micros = _currency_to_micros(float(default_cpc))
        ag_response = ad_group_service.mutate_ad_groups(customer_id=cid, operations=[ad_group_op])
        ad_group_resource_name = ag_response.results[0].resource_name
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(
            f"Failed creating ad group:\n{_format_googleads_exception(ex)}"
        ) from ex

    try:
        kw_ops = []
        for spec in kw_specs:
            op = client.get_type("AdGroupCriterionOperation")
            crit = op.create
            crit.ad_group = ad_group_resource_name
            crit.status = client.enums.AdGroupCriterionStatusEnum.ENABLED
            crit.keyword.text = spec["text"]
            crit.keyword.match_type = _parse_keyword_match_type(client, spec["match_type"])
            if use_manual_bids and default_cpc is not None and float(default_cpc) > 0:
                crit.cpc_bid_micros = _currency_to_micros(float(default_cpc))
            kw_ops.append(op)
        ad_group_criterion_service.mutate_ad_group_criteria(customer_id=cid, operations=kw_ops)
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(
            f"Ad group created, but keywords failed:\n{_format_googleads_exception(ex)}"
        ) from ex

    ad_resource_name = ""
    try:
        ad_group_ad_op = client.get_type("AdGroupAdOperation")
        aga = ad_group_ad_op.create
        aga.ad_group = ad_group_resource_name
        aga.status = ag_status
        ad = aga.ad
        ad.final_urls.append(url)
        rsa = ad.responsive_search_ad
        pin_n = max(0, int(pin_headline_count or 0))
        rsa.headlines.extend(
            _build_rsa_text_assets(client, hlist[:15], max_len=30, is_headline=True, pin_first_n_to_pos1=pin_n)
        )
        rsa.descriptions.extend(
            _build_rsa_text_assets(client, dlist[:4], max_len=90, is_headline=False)
        )
        p1 = _sanitize_rsa_path(path1)
        p2 = _sanitize_rsa_path(path2)
        if p1:
            rsa.path1 = p1
        if p2:
            rsa.path2 = p2
        ad_response = ad_group_ad_service.mutate_ad_group_ads(customer_id=cid, operations=[ad_group_ad_op])
        ad_resource_name = ad_response.results[0].resource_name
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(
            f"Ad group/keywords created, but RSA failed:\n{_format_googleads_exception(ex)}"
        ) from ex

    return AddAdGroupResult(
        customer_id=cid,
        campaign_id=cap_id,
        campaign_name=campaign_name,
        ad_group_id=_resource_tail_id(ad_group_resource_name),
        ad_group_resource_name=ad_group_resource_name,
        ad_resource_name=ad_resource_name,
        keyword_count=len(kw_specs),
        status="ENABLED" if enable_ad_group else "PAUSED",
    )


_DYNAMIC_INSERTION_RE = re.compile(
    r"^(\{(?:[Kk][Ee][Yy][Ww][Oo][Rr][Dd]|LOCATION\([^)]*\)):)([^}]*)(\})$"
)


def _sanitize_rsa_text(text: str, max_len: int) -> str:
    """Cắt text RSA theo max_len nhưng không cắt vỡ cú pháp {KeyWord:...} / {LOCATION(...):...}."""
    s = str(text).strip()
    m = _DYNAMIC_INSERTION_RE.match(s)
    if m:
        prefix, default_txt, suffix = m.group(1), m.group(2), m.group(3)
        if len(default_txt) > max_len:
            default_txt = default_txt[:max_len].rstrip()
        return f"{prefix}{default_txt}{suffix}"
    if len(s) <= max_len:
        return s
    # Nếu chứa cặp {..} (vd COUNTDOWN/CUSTOMIZER) và cắt ở max_len làm hở ngoặc '{' thì giữ nguyên để API kiểm tra.
    if "{" in s and "}" in s and s[:max_len].count("{") != s[:max_len].count("}"):
        return s
    return s[:max_len].rstrip()


def _sanitize_rsa_path(raw: Optional[str]) -> str:
    """Chuẩn hóa path1/path2 RSA (tối đa 15 ký tự, bỏ dấu / thừa)."""
    return str(raw or "").strip().strip("/")[:15]


def _normalize_rsa_items(items: Optional[Iterable[Any]]) -> List[Any]:
    """Chuẩn hóa danh sách headline/description (hỗ trợ cả str và dict {text, pin/pinned_field})."""
    out: List[Any] = []
    for item in items or []:
        if isinstance(item, dict):
            txt = str(item.get("text", "") or "").strip()
            if not txt:
                continue
            cleaned = dict(item)
            cleaned["text"] = txt
            out.append(cleaned)
        else:
            s = str(item or "").strip()
            if s:
                out.append(s)
    return out


def _resolve_pinned_field_name(item: Any, idx: int, *, is_headline: bool, pin_first_n_to_pos1: int) -> str:
    if isinstance(item, dict):
        raw_pf = str(item.get("pinned_field", "") or "").strip().upper()
        if raw_pf:
            allowed = ("HEADLINE_1", "HEADLINE_2", "HEADLINE_3") if is_headline else ("DESCRIPTION_1", "DESCRIPTION_2")
            if raw_pf not in allowed:
                raise GoogleAdsHelperError(f"pinned_field không hợp lệ: {raw_pf!r}. Hỗ trợ: {', '.join(allowed)}.")
            return raw_pf
        raw_pin = item.get("pin")
        if raw_pin not in (None, "", 0, "0", False):
            pos = int(raw_pin)
            if is_headline:
                if pos not in (1, 2, 3):
                    raise GoogleAdsHelperError(f"pin headline chỉ hỗ trợ 1, 2 hoặc 3 (nhận {pos}).")
                return f"HEADLINE_{pos}"
            if pos not in (1, 2):
                raise GoogleAdsHelperError(f"pin description chỉ hỗ trợ 1 hoặc 2 (nhận {pos}).")
            return f"DESCRIPTION_{pos}"
    if is_headline and pin_first_n_to_pos1 > 0 and idx < pin_first_n_to_pos1:
        return "HEADLINE_1"
    return ""


def _build_rsa_text_assets(
    client: GoogleAdsClient,
    items: Iterable[Any],
    *,
    max_len: int,
    is_headline: bool = True,
    pin_first_n_to_pos1: int = 0,
) -> List[Any]:
    out: List[Any] = []
    for idx, item in enumerate(items):
        raw_text = item.get("text", "") if isinstance(item, dict) else item
        s = _sanitize_rsa_text(str(raw_text or ""), max_len)
        if not s:
            continue
        asset = client.get_type("AdTextAsset")
        asset.text = s
        pf_name = _resolve_pinned_field_name(
            item,
            idx,
            is_headline=is_headline,
            pin_first_n_to_pos1=pin_first_n_to_pos1,
        )
        if pf_name:
            asset.pinned_field = _enum_member(client.enums.ServedAssetFieldTypeEnum, pf_name)
        out.append(asset)
    return out


def _parse_criterion_status(client: GoogleAdsClient, raw: Optional[str]) -> Any:
    name = (raw or "").strip().upper()
    if not name:
        raise GoogleAdsHelperError("status keyword không hợp lệ.")
    enum = client.enums.AdGroupCriterionStatusEnum
    value = getattr(enum, name, None)
    if value is None:
        raise GoogleAdsHelperError(f"status không hợp lệ: {raw!r}. Dùng ENABLED hoặc PAUSED.")
    return value


def _parse_ad_group_status(client: GoogleAdsClient, raw: Optional[str]) -> Any:
    name = (raw or "").strip().upper()
    if not name:
        raise GoogleAdsHelperError("status ad group không hợp lệ.")
    enum = client.enums.AdGroupStatusEnum
    value = getattr(enum, name, None)
    if value is None:
        raise GoogleAdsHelperError(f"status không hợp lệ: {raw!r}. Dùng ENABLED hoặc PAUSED.")
    return value


def update_responsive_search_ad(
    client: GoogleAdsClient,
    customer_id: str,
    ad_group_id: str,
    ad_id: str,
    *,
    final_url: Optional[str] = None,
    headlines: Optional[Iterable[Any]] = None,
    descriptions: Optional[Iterable[Any]] = None,
    status: Optional[str] = None,
    pin_headline_count: int = 0,
    path1: Optional[str] = None,
    path2: Optional[str] = None,
) -> UpdateResponsiveSearchAdResult:
    """Cập nhật RSA: headlines/descriptions/path1/path2/final_url qua AdService.mutate_ads; status qua AdGroupAdService."""
    cid = normalize_google_ads_customer_id(customer_id)
    ag_id = str(ad_group_id or "").strip().replace("-", "")
    aid = str(ad_id or "").strip().replace("-", "")
    if not cid or not ag_id.isdigit() or not aid.isdigit():
        raise GoogleAdsHelperError("customer_id, ad_group_id và ad_id hợp lệ là bắt buộc.")

    hlist = _normalize_rsa_items(headlines)
    dlist = _normalize_rsa_items(descriptions)
    url = (final_url or "").strip()
    p1 = _sanitize_rsa_path(path1)
    p2 = _sanitize_rsa_path(path2)

    if not url and not hlist and not dlist and not status and not p1 and not p2:
        raise GoogleAdsHelperError(
            "Cần ít nhất một field cập nhật: final_url, headlines, descriptions, path1, path2 hoặc status."
        )
    if hlist and len(hlist) < 3:
        raise GoogleAdsHelperError("headlines cần ít nhất 3 dòng khi cập nhật.")
    if dlist and len(dlist) < 2:
        raise GoogleAdsHelperError("descriptions cần ít nhất 2 dòng khi cập nhật.")

    ga_service = client.get_service("GoogleAdsService")
    verify_q = f"""
        SELECT ad_group_ad.ad.type, ad_group_ad.status
        FROM ad_group_ad
        WHERE ad_group.id = {ag_id}
          AND ad_group_ad.ad.id = {aid}
          AND ad_group_ad.status != REMOVED
        LIMIT 1
    """.strip()
    try:
        rows = list(ga_service.search(customer_id=cid, query=verify_q))
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(
            f"Không đọc được ad_group_ad {ag_id}/{aid}:\n{_format_googleads_exception(ex)}"
        ) from ex
    if not rows:
        raise GoogleAdsHelperError(f"Không tìm thấy ad {aid} trong ad group {ag_id}.")
    ad_type = _proto_enum_name(getattr(rows[0].ad_group_ad.ad, "type_", None))
    if ad_type and ad_type not in ("RESPONSIVE_SEARCH_AD", "RESPONSIVE_SEARCH_AD_LEGACY"):
        raise GoogleAdsHelperError(f"Ad {aid} không phải Responsive Search Ad (type={ad_type}).")

    ad_group_ad_service = client.get_service("AdGroupAdService")
    ad_service = client.get_service("AdService")
    ad_group_ad_resource_name = ad_group_ad_service.ad_group_ad_path(cid, ag_id, aid)
    ad_resource_name = ad_service.ad_path(cid, aid)
    updated_fields: List[str] = []

    if url or hlist or dlist or p1 or p2:
        ad_op = client.get_type("AdOperation")
        ad = ad_op.update
        ad.resource_name = ad_resource_name
        ad_mask_paths: List[str] = []

        if url:
            ad.final_urls.append(url)
            ad_mask_paths.append("final_urls")
        if hlist:
            pin_n = max(0, int(pin_headline_count or 0))
            assets = _build_rsa_text_assets(
                client,
                hlist[:15],
                max_len=30,
                is_headline=True,
                pin_first_n_to_pos1=pin_n,
            )
            del ad.responsive_search_ad.headlines[:]
            ad.responsive_search_ad.headlines.extend(assets)
            ad_mask_paths.append("responsive_search_ad.headlines")
        if dlist:
            assets = _build_rsa_text_assets(client, dlist[:4], max_len=90, is_headline=False)
            del ad.responsive_search_ad.descriptions[:]
            ad.responsive_search_ad.descriptions.extend(assets)
            ad_mask_paths.append("responsive_search_ad.descriptions")
        if p1:
            ad.responsive_search_ad.path1 = p1
            ad_mask_paths.append("responsive_search_ad.path1")
        if p2:
            ad.responsive_search_ad.path2 = p2
            ad_mask_paths.append("responsive_search_ad.path2")

        ad_op.update_mask.CopyFrom(FieldMask(paths=ad_mask_paths))
        try:
            ad_service.mutate_ads(customer_id=cid, operations=[ad_op])
        except GoogleAdsException as ex:
            raise GoogleAdsHelperError(
                f"Google Ads API error updating RSA content (AdService):\n{_format_googleads_exception(ex)}"
            ) from ex
        updated_fields.extend(ad_mask_paths)

    if status:
        aga_op = client.get_type("AdGroupAdOperation")
        aga = aga_op.update
        aga.resource_name = ad_group_ad_resource_name
        aga.status = _parse_ad_group_ad_status(client, status)
        aga_op.update_mask.CopyFrom(FieldMask(paths=["status"]))
        try:
            ad_group_ad_service.mutate_ad_group_ads(customer_id=cid, operations=[aga_op])
        except GoogleAdsException as ex:
            raise GoogleAdsHelperError(
                f"Google Ads API error updating RSA status:\n{_format_googleads_exception(ex)}"
            ) from ex
        updated_fields.append("status")

    return UpdateResponsiveSearchAdResult(
        customer_id=cid,
        ad_group_id=ag_id,
        ad_id=aid,
        ad_group_ad_resource_name=ad_group_ad_resource_name,
        updated_fields=tuple(updated_fields),
    )


def _parse_ad_group_ad_status(client: GoogleAdsClient, raw: Optional[str]) -> Any:
    name = (raw or "").strip().upper()
    enum = client.enums.AdGroupAdStatusEnum
    value = getattr(enum, name, None)
    if value is None:
        raise GoogleAdsHelperError(f"status ad không hợp lệ: {raw!r}. Dùng ENABLED hoặc PAUSED.")
    return value


def update_ad_group(
    client: GoogleAdsClient,
    customer_id: str,
    ad_group_id: str,
    *,
    ad_group_name: Optional[str] = None,
    status: Optional[str] = None,
    default_cpc: Optional[float] = None,
) -> UpdateAdGroupResult:
    """Cập nhật ad group Search: tên, trạng thái, CPC mặc định (MANUAL_CPC)."""
    cid = normalize_google_ads_customer_id(customer_id)
    ag_id = str(ad_group_id or "").strip().replace("-", "")
    if not cid or not ag_id.isdigit():
        raise GoogleAdsHelperError("customer_id và ad_group_id hợp lệ là bắt buộc.")

    name = (ad_group_name or "").strip()
    if not name and not status and (default_cpc is None or float(default_cpc) <= 0):
        raise GoogleAdsHelperError(
            "Cần ít nhất một field: ad_group_name, status hoặc default_cpc."
        )

    if default_cpc is not None and float(default_cpc) > 0:
        cap_id = _ad_group_campaign_id(client, cid, ag_id)
        if not _campaign_is_manual_cpc(client, cid, cap_id):
            raise GoogleAdsHelperError(
                "Campaign không MANUAL_CPC — không thể set default_cpc trên ad group."
            )

    ad_group_service = client.get_service("AdGroupService")
    resource_name = ad_group_service.ad_group_path(cid, ag_id)
    op = client.get_type("AdGroupOperation")
    ag = op.update
    ag.resource_name = resource_name
    mask_paths: List[str] = []

    if name:
        ag.name = name
        mask_paths.append("name")
    if status:
        ag.status = _parse_ad_group_status(client, status)
        mask_paths.append("status")
    if default_cpc is not None and float(default_cpc) > 0:
        ag.cpc_bid_micros = _currency_to_micros(float(default_cpc))
        mask_paths.append("cpc_bid_micros")

    op.update_mask.CopyFrom(FieldMask(paths=mask_paths))
    try:
        ad_group_service.mutate_ad_groups(customer_id=cid, operations=[op])
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(
            f"Google Ads API error updating ad group:\n{_format_googleads_exception(ex)}"
        ) from ex

    return UpdateAdGroupResult(
        customer_id=cid,
        ad_group_id=ag_id,
        ad_group_resource_name=resource_name,
        updated_fields=tuple(mask_paths),
    )


def _ad_group_campaign_id(client: GoogleAdsClient, customer_id: str, ad_group_id: str) -> str:
    ga_service = client.get_service("GoogleAdsService")
    q = f"""
        SELECT campaign.id
        FROM ad_group
        WHERE ad_group.id = {ad_group_id}
          AND ad_group.status != REMOVED
        LIMIT 1
    """.strip()
    rows = list(ga_service.search(customer_id=customer_id, query=q))
    if not rows:
        raise GoogleAdsHelperError(f"Không tìm thấy ad group {ad_group_id}.")
    return str(rows[0].campaign.id)


def _resolve_keyword_criterion_id(
    client: GoogleAdsClient,
    customer_id: str,
    ad_group_id: str,
    spec: Dict[str, Any],
) -> str:
    crit_id = str(spec.get("criterion_id", "") or "").strip().replace("-", "")
    if crit_id.isdigit():
        return crit_id
    text = str(spec.get("text", "") or spec.get("keyword_text", "") or "").strip()
    if not text:
        raise GoogleAdsHelperError("Mỗi keyword cần criterion_id hoặc text.")
    match_type = str(spec.get("match_type", "PHRASE") or "PHRASE").strip().upper()
    ga_service = client.get_service("GoogleAdsService")
    q = f"""
        SELECT ad_group_criterion.criterion_id
        FROM ad_group_criterion
        WHERE ad_group.id = {ad_group_id}
          AND ad_group_criterion.type = KEYWORD
          AND ad_group_criterion.negative = FALSE
          AND ad_group_criterion.keyword.text = {text!r}
          AND ad_group_criterion.keyword.match_type = {match_type}
        LIMIT 1
    """.strip()
    try:
        rows = list(ga_service.search(customer_id=customer_id, query=q))
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(
            f"Không tra được criterion_id cho keyword {text!r}:\n{_format_googleads_exception(ex)}"
        ) from ex
    if not rows:
        raise GoogleAdsHelperError(f"Không tìm thấy keyword {text!r} ({match_type}) trong ad group {ad_group_id}.")
    return str(rows[0].ad_group_criterion.criterion_id)


def add_keywords_to_ad_group(
    client: GoogleAdsClient,
    customer_id: str,
    ad_group_id: str,
    keywords: Iterable[Dict[str, Any]],
    *,
    default_cpc: Optional[float] = None,
) -> AddKeywordsResult:
    """
    Thêm keyword mới vào ad group Search đã có.
    Mỗi phần tử: {text, match_type?} và tuỳ chọn cpc_bid (chỉ MANUAL_CPC).
    """
    cid = normalize_google_ads_customer_id(customer_id)
    ag_id = str(ad_group_id or "").strip().replace("-", "")
    if not cid or not ag_id.isdigit():
        raise GoogleAdsHelperError("customer_id và ad_group_id hợp lệ là bắt buộc.")

    kw_specs: List[Dict[str, Any]] = []
    for item in keywords:
        if not isinstance(item, dict):
            continue
        text = str(item.get("text", "") or item.get("keyword_text", "") or "").strip()
        if not text:
            continue
        spec: Dict[str, Any] = {
            "text": text,
            "match_type": str(item.get("match_type", "PHRASE") or "PHRASE"),
        }
        cpc_raw = item.get("cpc_bid", item.get("default_cpc"))
        if cpc_raw not in (None, "", 0, "0"):
            spec["cpc_bid"] = float(cpc_raw)
        kw_specs.append(spec)
    if not kw_specs:
        raise GoogleAdsHelperError("Cần mảng keywords với text (và match_type tuỳ chọn).")

    cap_id = _ad_group_campaign_id(client, cid, ag_id)
    use_manual = _campaign_is_manual_cpc(client, cid, cap_id)
    if default_cpc is not None and float(default_cpc) > 0 and not use_manual:
        raise GoogleAdsHelperError(
            "Campaign không MANUAL_CPC — bỏ default_cpc / cpc_bid (campaign auto-bid tự giá thầu)."
        )
    for spec in kw_specs:
        if "cpc_bid" in spec and not use_manual:
            raise GoogleAdsHelperError(
                f"Campaign auto-bid — không set cpc_bid cho keyword {spec['text']!r}."
            )

    ad_group_service = client.get_service("AdGroupService")
    ad_group_resource_name = ad_group_service.ad_group_path(cid, ag_id)
    ad_group_criterion_service = client.get_service("AdGroupCriterionService")
    ops = []
    for spec in kw_specs:
        op = client.get_type("AdGroupCriterionOperation")
        crit = op.create
        crit.ad_group = ad_group_resource_name
        crit.status = client.enums.AdGroupCriterionStatusEnum.ENABLED
        crit.keyword.text = spec["text"]
        crit.keyword.match_type = _parse_keyword_match_type(client, spec["match_type"])
        bid = spec.get("cpc_bid")
        if bid is None and default_cpc is not None and float(default_cpc) > 0:
            bid = float(default_cpc)
        if use_manual and bid is not None and float(bid) > 0:
            crit.cpc_bid_micros = _currency_to_micros(float(bid))
        ops.append(op)

    try:
        resp = ad_group_criterion_service.mutate_ad_group_criteria(customer_id=cid, operations=ops)
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(
            f"Google Ads API error adding keywords:\n{_format_googleads_exception(ex)}"
        ) from ex

    resource_names = tuple(str(r.resource_name) for r in resp.results)
    return AddKeywordsResult(
        customer_id=cid,
        ad_group_id=ag_id,
        campaign_id=cap_id,
        added_count=len(resource_names),
        resource_names=resource_names,
    )


def _ad_text_asset_texts(assets: Any) -> Tuple[str, ...]:
    out: List[str] = []
    for asset in assets or []:
        text = str(getattr(asset, "text", "") or "").strip()
        if text:
            out.append(text)
    return tuple(out)


def list_responsive_search_ads(
    client: GoogleAdsClient,
    customer_id: str,
    *,
    ad_id: Optional[str] = None,
    ad_group_id: Optional[str] = None,
    campaign_id: Optional[str] = None,
) -> List[ResponsiveSearchAdDetail]:
    """Đọc copy RSA hiện tại (headlines, descriptions, final_urls)."""
    cid = normalize_google_ads_customer_id(customer_id)
    if not cid:
        raise GoogleAdsHelperError("customer_id hợp lệ là bắt buộc.")

    where_extra = ""
    aid = str(ad_id or "").strip().replace("-", "")
    ag_id = str(ad_group_id or "").strip().replace("-", "")
    cap_id = str(campaign_id or "").strip().replace("-", "")
    if aid:
        if not aid.isdigit():
            raise GoogleAdsHelperError("ad_id không hợp lệ.")
        where_extra += f"\n          AND ad_group_ad.ad.id = {aid}"
    if ag_id:
        if not ag_id.isdigit():
            raise GoogleAdsHelperError("ad_group_id không hợp lệ.")
        where_extra += f"\n          AND ad_group.id = {ag_id}"
    if cap_id:
        if not cap_id.isdigit():
            raise GoogleAdsHelperError("campaign_id không hợp lệ.")
        where_extra += f"\n          AND campaign.id = {cap_id}"

    ga_service = client.get_service("GoogleAdsService")
    query = f"""
        SELECT
          customer.id,
          customer.descriptive_name,
          campaign.id,
          campaign.name,
          ad_group.id,
          ad_group.name,
          ad_group_ad.ad.id,
          ad_group_ad.status,
          ad_group_ad.ad.final_urls,
          ad_group_ad.ad.responsive_search_ad.headlines,
          ad_group_ad.ad.responsive_search_ad.descriptions,
          ad_group_ad.ad.responsive_search_ad.path1,
          ad_group_ad.ad.responsive_search_ad.path2
        FROM ad_group_ad
        WHERE ad_group_ad.status != REMOVED
          AND ad_group_ad.ad.type = RESPONSIVE_SEARCH_AD
          {where_extra}
        ORDER BY campaign.name, ad_group.name, ad_group_ad.ad.id
    """.strip()

    rows: List[ResponsiveSearchAdDetail] = []
    try:
        stream = ga_service.search_stream(customer_id=cid, query=query)
        for batch in stream:
            for r in batch.results:
                ad = r.ad_group_ad.ad
                rsa = ad.responsive_search_ad
                rows.append(
                    ResponsiveSearchAdDetail(
                        customer_id=str(r.customer.id),
                        customer_name=str(r.customer.descriptive_name or ""),
                        campaign_id=str(r.campaign.id),
                        campaign_name=str(r.campaign.name or ""),
                        ad_group_id=str(r.ad_group.id),
                        ad_group_name=str(r.ad_group.name or ""),
                        ad_id=str(ad.id),
                        status=_proto_enum_name(getattr(r.ad_group_ad, "status", None)),
                        final_urls=tuple(str(u) for u in (ad.final_urls or []) if str(u).strip()),
                        headlines=_ad_text_asset_texts(rsa.headlines),
                        descriptions=_ad_text_asset_texts(rsa.descriptions),
                        path1=str(getattr(rsa, "path1", "") or ""),
                        path2=str(getattr(rsa, "path2", "") or ""),
                    )
                )
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(
            f"Google Ads API error listing RSA for customer {cid}:\n{_format_googleads_exception(ex)}"
        ) from ex
    except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
        raise GoogleAdsHelperError(f"Transport error for customer {cid}: {ex}") from ex
    return rows


def list_ad_groups_for_customer(
    client: GoogleAdsClient,
    customer_id: str,
    *,
    campaign_id: Optional[str] = None,
) -> List[AdGroupMetadataRow]:
    """Danh sách ad group (metadata), bỏ REMOVED."""
    cid = normalize_google_ads_customer_id(customer_id)
    if not cid:
        raise GoogleAdsHelperError("customer_id hợp lệ là bắt buộc.")

    where_extra = ""
    cap_id = str(campaign_id or "").strip().replace("-", "")
    if cap_id:
        if not cap_id.isdigit():
            raise GoogleAdsHelperError("campaign_id không hợp lệ.")
        where_extra = f"\n          AND campaign.id = {cap_id}"

    ga_service = client.get_service("GoogleAdsService")
    query = f"""
        SELECT
          customer.id,
          customer.descriptive_name,
          campaign.id,
          campaign.name,
          ad_group.id,
          ad_group.name,
          ad_group.status,
          ad_group.type,
          ad_group.cpc_bid_micros
        FROM ad_group
        WHERE ad_group.status != REMOVED
          {where_extra}
        ORDER BY campaign.name, ad_group.name
    """.strip()

    rows: List[AdGroupMetadataRow] = []
    try:
        stream = ga_service.search_stream(customer_id=cid, query=query)
        for batch in stream:
            for r in batch.results:
                ag = r.ad_group
                rows.append(
                    AdGroupMetadataRow(
                        customer_id=str(r.customer.id),
                        customer_name=str(r.customer.descriptive_name or ""),
                        campaign_id=str(r.campaign.id),
                        campaign_name=str(r.campaign.name or ""),
                        ad_group_id=str(ag.id),
                        ad_group_name=str(ag.name or ""),
                        status=_proto_enum_name(getattr(ag, "status", None)),
                        ad_group_type=_proto_enum_name(getattr(ag, "type_", None)),
                        cpc_bid=_micros_to_currency(getattr(ag, "cpc_bid_micros", None)),
                    )
                )
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(
            f"Google Ads API error listing ad groups for customer {cid}:\n{_format_googleads_exception(ex)}"
        ) from ex
    except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
        raise GoogleAdsHelperError(f"Transport error for customer {cid}: {ex}") from ex
    return rows


def _enum_member(enum_obj: Any, name: str) -> Any:
    """Tra cứu an toàn enum member trên cả client.enums.<Enum> và nested proto-plus enum."""
    val = getattr(enum_obj, name, None)
    if val is not None:
        return val
    cls_name = getattr(enum_obj, "__name__", "")
    if cls_name.endswith("Enum"):
        nested = getattr(enum_obj, cls_name[:-4], None)
        if nested is not None:
            val = getattr(nested, name, None)
            if val is not None:
                return val
    raise GoogleAdsHelperError(f"Không tìm thấy enum member {name!r} trong {enum_obj!r}.")


def _parse_positive_geo_target_type(client: GoogleAdsClient, raw: Optional[str]) -> Tuple[Any, str]:
    """Chuẩn hóa PositiveGeoTargetTypeEnum (mặc định PRESENCE)."""
    norm = (raw or "PRESENCE").strip().upper().replace("-", "_").replace(" ", "_")
    aliases = {
        "": "PRESENCE",
        "PRESENCE": "PRESENCE",
        "PRESENCE_ONLY": "PRESENCE",
        "SU_HIEN_DIEN": "PRESENCE",
        "HIEN_DIEN": "PRESENCE",
        "PRESENCE_OR_INTEREST": "PRESENCE_OR_INTEREST",
        "DEFAULT": "PRESENCE_OR_INTEREST",
        "SEARCH_INTEREST": "SEARCH_INTEREST",
    }
    canonical = aliases.get(norm, norm)
    if canonical not in ("PRESENCE", "PRESENCE_OR_INTEREST", "SEARCH_INTEREST"):
        raise GoogleAdsHelperError(
            f"positive_geo_target_type không hợp lệ: {raw!r}. "
            "Dùng PRESENCE (Sự hiện diện), PRESENCE_OR_INTEREST hoặc SEARCH_INTEREST."
        )
    enum_obj = client.enums.PositiveGeoTargetTypeEnum
    return _enum_member(enum_obj, canonical), canonical


_DAY_ALIASES: Dict[str, Tuple[str, ...]] = {
    "MONDAY": ("MONDAY",),
    "MON": ("MONDAY",),
    "T2": ("MONDAY",),
    "THU2": ("MONDAY",),
    "2": ("MONDAY",),
    "TUESDAY": ("TUESDAY",),
    "TUE": ("TUESDAY",),
    "T3": ("TUESDAY",),
    "THU3": ("TUESDAY",),
    "3": ("TUESDAY",),
    "WEDNESDAY": ("WEDNESDAY",),
    "WED": ("WEDNESDAY",),
    "T4": ("WEDNESDAY",),
    "THU4": ("WEDNESDAY",),
    "4": ("WEDNESDAY",),
    "THURSDAY": ("THURSDAY",),
    "THU": ("THURSDAY",),
    "T5": ("THURSDAY",),
    "THU5": ("THURSDAY",),
    "5": ("THURSDAY",),
    "FRIDAY": ("FRIDAY",),
    "FRI": ("FRIDAY",),
    "T6": ("FRIDAY",),
    "THU6": ("FRIDAY",),
    "6": ("FRIDAY",),
    "SATURDAY": ("SATURDAY",),
    "SAT": ("SATURDAY",),
    "T7": ("SATURDAY",),
    "THU7": ("SATURDAY",),
    "7": ("SATURDAY",),
    "SUNDAY": ("SUNDAY",),
    "SUN": ("SUNDAY",),
    "CN": ("SUNDAY",),
    "8": ("SUNDAY",),
    "WEEKDAYS": ("MONDAY", "TUESDAY", "WEDNESDAY", "THURSDAY", "FRIDAY"),
    "T2-T6": ("MONDAY", "TUESDAY", "WEDNESDAY", "THURSDAY", "FRIDAY"),
    "MON-FRI": ("MONDAY", "TUESDAY", "WEDNESDAY", "THURSDAY", "FRIDAY"),
    "WEEKEND": ("SATURDAY", "SUNDAY"),
    "ALL": ("MONDAY", "TUESDAY", "WEDNESDAY", "THURSDAY", "FRIDAY", "SATURDAY", "SUNDAY"),
    "EVERYDAY": ("MONDAY", "TUESDAY", "WEDNESDAY", "THURSDAY", "FRIDAY", "SATURDAY", "SUNDAY"),
}

_MINUTE_ENUM_NAMES: Dict[int, str] = {
    0: "ZERO",
    15: "FIFTEEN",
    30: "THIRTY",
    45: "FORTY_FIVE",
}


def _expand_schedule_days(raw_days: Any) -> List[str]:
    if raw_days is None:
        return []
    tokens: List[str] = []
    if isinstance(raw_days, (list, tuple)):
        tokens = [str(x).strip() for x in raw_days if str(x).strip()]
    else:
        tokens = [p.strip() for p in str(raw_days).split(",") if p.strip()]
    out: List[str] = []
    for tok in tokens:
        key = tok.upper().replace(" ", "")
        days = _DAY_ALIASES.get(key)
        if not days:
            raise GoogleAdsHelperError(
                f"Ngày trong tuần không hợp lệ: {tok!r}. "
                "Dùng MONDAY..SUNDAY, T2..T7, CN hoặc WEEKDAYS."
            )
        for d in days:
            if d not in out:
                out.append(d)
    return out


def _parse_hhmm(raw: Any, *, field_name: str, allow_24: bool) -> Tuple[int, int]:
    s = str(raw or "").strip()
    if ":" not in s:
        raise GoogleAdsHelperError(f"{field_name} phải có dạng HH:MM (vd 08:00, 16:30), nhận {raw!r}.")
    parts = s.split(":", 1)
    if not (parts[0].isdigit() and parts[1].isdigit()):
        raise GoogleAdsHelperError(f"{field_name} không hợp lệ: {raw!r}.")
    hour, minute = int(parts[0]), int(parts[1])
    max_h = 24 if allow_24 else 23
    if hour < 0 or hour > max_h:
        raise GoogleAdsHelperError(f"{field_name} giờ phải từ 0 đến {max_h}, nhận {hour}.")
    if minute not in _MINUTE_ENUM_NAMES:
        raise GoogleAdsHelperError(f"{field_name} phút chỉ chấp nhận 00, 15, 30, 45 (nhận {minute}).")
    if hour == 24 and minute != 0:
        raise GoogleAdsHelperError(f"{field_name} khi giờ = 24 thì phút phải là 00.")
    return hour, minute


def parse_ad_schedule_specs(raw: Any) -> List[Dict[str, Any]]:
    """
    Chuẩn hóa danh sách Ad Schedule thành [{day_of_week, start_hour, start_minute, end_hour, end_minute}].
    Hỗ trợ 2 dạng:
    - Chi tiết: {"day_of_week": "MONDAY", "start_hour": 8, "start_minute": 0, "end_hour": 12, "end_minute": 0}
    - Rút gọn:  {"days": ["T2","T3","T4","T5","T6"], "start": "08:00", "end": "12:00"} (hoặc "day": "WEEKDAYS")
    """
    if raw is None or raw == "":
        return []
    data = raw
    if isinstance(raw, str):
        s = raw.strip()
        if not s:
            return []
        try:
            data = json.loads(s)
        except json.JSONDecodeError as e:
            raise GoogleAdsHelperError(f"ad_schedules_json không hợp lệ: {e}") from e
    if isinstance(data, dict):
        data = [data]
    if not isinstance(data, list):
        raise GoogleAdsHelperError("ad_schedules phải là JSON array hoặc object.")

    out: List[Dict[str, Any]] = []
    seen: set[Tuple[str, int, int, int, int]] = set()
    for item in data:
        if not isinstance(item, dict):
            raise GoogleAdsHelperError("Mỗi phần tử trong ad_schedules phải là object JSON.")
        days_raw = item.get("days", item.get("day_of_week", item.get("day")))
        days = _expand_schedule_days(days_raw)
        if not days:
            raise GoogleAdsHelperError(f"Thiếu day_of_week / days trong schedule item: {item!r}.")

        if "start" in item and item["start"] is not None:
            sh, sm = _parse_hhmm(item["start"], field_name="start", allow_24=False)
        else:
            sh = int(item.get("start_hour", 0))
            sm = int(item.get("start_minute", 0))
            if sh < 0 or sh > 23:
                raise GoogleAdsHelperError(f"start_hour phải 0..23, nhận {sh}.")
            if sm not in _MINUTE_ENUM_NAMES:
                raise GoogleAdsHelperError(f"start_minute chỉ nhận 0/15/30/45, nhận {sm}.")

        if "end" in item and item["end"] is not None:
            eh, em = _parse_hhmm(item["end"], field_name="end", allow_24=True)
        else:
            eh = int(item.get("end_hour", 24))
            em = int(item.get("end_minute", 0))
            if eh < 0 or eh > 24:
                raise GoogleAdsHelperError(f"end_hour phải 0..24, nhận {eh}.")
            if em not in _MINUTE_ENUM_NAMES:
                raise GoogleAdsHelperError(f"end_minute chỉ nhận 0/15/30/45, nhận {em}.")
            if eh == 24 and em != 0:
                raise GoogleAdsHelperError("end_hour = 24 thì end_minute phải là 0.")

        if (eh * 60 + em) <= (sh * 60 + sm):
            raise GoogleAdsHelperError(
                f"Khung giờ kết thúc ({eh:02d}:{em:02d}) phải lớn hơn bắt đầu ({sh:02d}:{sm:02d})."
            )

        for d in days:
            key = (d, sh, sm, eh, em)
            if key in seen:
                continue
            seen.add(key)
            out.append(
                {
                    "day_of_week": d,
                    "start_hour": sh,
                    "start_minute": sm,
                    "end_hour": eh,
                    "end_minute": em,
                }
            )
    return out


def _apply_campaign_ad_schedules(
    client: GoogleAdsClient,
    cid: str,
    campaign_resource_name: str,
    campaign_id: str,
    schedules: List[Dict[str, Any]],
    *,
    replace_existing: bool = True,
) -> SetAdScheduleResult:
    ga_service = client.get_service("GoogleAdsService")
    campaign_criterion_service = client.get_service("CampaignCriterionService")
    day_enum = client.enums.DayOfWeekEnum
    min_enum = client.enums.MinuteOfHourEnum

    ops: List[Any] = []
    removed_count = 0
    if replace_existing:
        q = (
            "SELECT campaign_criterion.resource_name "
            "FROM campaign_criterion "
            f"WHERE campaign.id = {campaign_id} "
            "AND campaign_criterion.type = AD_SCHEDULE "
            "AND campaign_criterion.status != REMOVED"
        )
        try:
            for row in ga_service.search(customer_id=cid, query=q):
                rn = str(getattr(row.campaign_criterion, "resource_name", "") or "")
                if rn:
                    rm_op = client.get_type("CampaignCriterionOperation")
                    rm_op.remove = rn
                    ops.append(rm_op)
                    removed_count += 1
        except GoogleAdsException as ex:
            raise GoogleAdsHelperError(
                f"Google Ads API error querying existing ad schedules:\n{_format_googleads_exception(ex)}"
            ) from ex

    for spec in schedules:
        op = client.get_type("CampaignCriterionOperation")
        crit = op.create
        crit.campaign = campaign_resource_name
        sched = crit.ad_schedule
        sched.day_of_week = _enum_member(day_enum, spec["day_of_week"])
        sched.start_hour = int(spec["start_hour"])
        sched.start_minute = _enum_member(min_enum, _MINUTE_ENUM_NAMES[int(spec["start_minute"])])
        sched.end_hour = int(spec["end_hour"])
        sched.end_minute = _enum_member(min_enum, _MINUTE_ENUM_NAMES[int(spec["end_minute"])])
        ops.append(op)

    added_rns: List[str] = []
    if ops:
        try:
            resp = campaign_criterion_service.mutate_campaign_criteria(customer_id=cid, operations=ops)
            # Kết quả xóa đứng trước, kết quả tạo mới đứng sau.
            added_rns = [r.resource_name for r in resp.results[removed_count:]]
        except GoogleAdsException as ex:
            raise GoogleAdsHelperError(
                f"Google Ads API error setting ad schedule:\n{_format_googleads_exception(ex)}"
            ) from ex
        except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
            raise GoogleAdsHelperError(f"Transport error for customer {cid}: {ex}") from ex

    return SetAdScheduleResult(
        customer_id=cid,
        campaign_id=campaign_id,
        removed_count=removed_count,
        added_count=len(schedules),
        resource_names=tuple(added_rns),
    )


def set_campaign_ad_schedule(
    client: GoogleAdsClient,
    customer_id: str,
    campaign_id: str,
    *,
    ad_schedules: Any,
    replace_existing: bool = True,
) -> SetAdScheduleResult:
    """Cài đặt hoặc thay thế lịch chạy quảng cáo (Ad Schedule) cho campaign có sẵn."""
    cid = normalize_google_ads_customer_id(customer_id)
    cap_id = str(campaign_id or "").strip().replace("-", "")
    if not cid or not cap_id.isdigit():
        raise GoogleAdsHelperError("customer_id và campaign_id hợp lệ là bắt buộc.")
    specs = parse_ad_schedule_specs(ad_schedules)
    if not specs and not replace_existing:
        raise GoogleAdsHelperError("Cần truyền ít nhất 1 khung giờ ad_schedules.")
    campaign_service = client.get_service("CampaignService")
    campaign_rn = campaign_service.campaign_path(cid, cap_id)
    return _apply_campaign_ad_schedules(
        client,
        cid,
        campaign_rn,
        cap_id,
        specs,
        replace_existing=replace_existing,
    )


def _parse_campaign_status(client: GoogleAdsClient, raw: Optional[str]) -> Any:
    name = (raw or "").strip().upper()
    enum = client.enums.CampaignStatusEnum
    value = getattr(enum, name, None)
    if value is None or name not in ("ENABLED", "PAUSED", "REMOVED"):
        raise GoogleAdsHelperError(
            f"status campaign không hợp lệ: {raw!r}. Dùng ENABLED, PAUSED hoặc REMOVED."
        )
    return value


def update_campaign(
    client: GoogleAdsClient,
    customer_id: str,
    campaign_id: str,
    *,
    campaign_name: Optional[str] = None,
    status: Optional[str] = None,
    target_search_network: Optional[bool] = None,
    target_content_network: Optional[bool] = None,
    positive_geo_target_type: Optional[str] = None,
    ad_schedules: Optional[Any] = None,
) -> UpdateCampaignResult:
    """
    Cập nhật campaign: tên, status (ENABLED/PAUSED/REMOVED), Search Partners,
    Mạng Hiển thị, tùy chọn vị trí (PRESENCE / PRESENCE_OR_INTEREST) và Lịch quảng cáo.
    """
    cid = normalize_google_ads_customer_id(customer_id)
    cap_id = str(campaign_id or "").strip().replace("-", "")
    if not cid or not cap_id.isdigit():
        raise GoogleAdsHelperError("customer_id và campaign_id hợp lệ là bắt buộc.")

    name = (campaign_name or "").strip()
    has_other_updates = any(
        [
            bool(name),
            target_search_network is not None,
            target_content_network is not None,
            bool((positive_geo_target_type or "").strip()),
            ad_schedules is not None,
        ]
    )
    if not status and not has_other_updates:
        raise GoogleAdsHelperError(
            "Cần ít nhất một field cập nhật: campaign_name, status, target_search_network, "
            "target_content_network, positive_geo_target_type hoặc ad_schedules."
        )

    if status and str(status).strip().upper() == "REMOVED" and has_other_updates:
        raise GoogleAdsHelperError(
            "Khi xóa campaign (status=REMOVED) không cập nhật field khác cùng lúc — chỉ truyền status=REMOVED."
        )

    campaign_service = client.get_service("CampaignService")
    resource_name = campaign_service.campaign_path(cid, cap_id)
    op = client.get_type("CampaignOperation")
    camp = op.update
    camp.resource_name = resource_name
    mask_paths: List[str] = []
    if name:
        camp.name = name
        mask_paths.append("name")
    if status:
        camp.status = _parse_campaign_status(client, status)
        mask_paths.append("status")
    if target_search_network is not None:
        camp.network_settings.target_search_network = bool(target_search_network)
        mask_paths.append("network_settings.target_search_network")
    if target_content_network is not None:
        camp.network_settings.target_content_network = bool(target_content_network)
        mask_paths.append("network_settings.target_content_network")
    if (positive_geo_target_type or "").strip():
        geo_enum_val, _ = _parse_positive_geo_target_type(client, positive_geo_target_type)
        camp.geo_target_type_setting.positive_geo_target_type = geo_enum_val
        mask_paths.append("geo_target_type_setting.positive_geo_target_type")

    updated_fields: List[str] = list(mask_paths)
    if mask_paths:
        op.update_mask.CopyFrom(FieldMask(paths=mask_paths))
        try:
            campaign_service.mutate_campaigns(customer_id=cid, operations=[op])
        except GoogleAdsException as ex:
            raise GoogleAdsHelperError(
                f"Google Ads API error updating campaign:\n{_format_googleads_exception(ex)}"
            ) from ex

    if ad_schedules is not None:
        specs = parse_ad_schedule_specs(ad_schedules)
        _apply_campaign_ad_schedules(client, cid, resource_name, cap_id, specs, replace_existing=True)
        updated_fields.append("ad_schedule")

    return UpdateCampaignResult(
        customer_id=cid,
        campaign_id=cap_id,
        campaign_resource_name=resource_name,
        updated_fields=tuple(updated_fields),
    )


def update_campaign_budget(
    client: GoogleAdsClient,
    customer_id: str,
    campaign_id: str,
    *,
    daily_budget: float,
) -> UpdateCampaignBudgetResult:
    """Đổi ngân sách ngày của campaign (campaign budget amount_micros)."""
    cid = normalize_google_ads_customer_id(customer_id)
    cap_id = str(campaign_id or "").strip().replace("-", "")
    if not cid or not cap_id.isdigit():
        raise GoogleAdsHelperError("customer_id và campaign_id hợp lệ là bắt buộc.")
    if daily_budget is None or float(daily_budget) <= 0:
        raise GoogleAdsHelperError("daily_budget phải > 0.")

    ga_service = client.get_service("GoogleAdsService")
    q = f"""
        SELECT
          campaign.id,
          campaign.campaign_budget,
          campaign_budget.amount_micros
        FROM campaign
        WHERE campaign.id = {cap_id}
          AND campaign.status != REMOVED
        LIMIT 1
    """.strip()
    try:
        rows = list(ga_service.search(customer_id=cid, query=q))
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(
            f"Không đọc được budget campaign {cap_id}:\n{_format_googleads_exception(ex)}"
        ) from ex
    if not rows:
        raise GoogleAdsHelperError(f"Không tìm thấy campaign {cap_id}.")

    budget_rn = str(rows[0].campaign.campaign_budget or "")
    if not budget_rn:
        raise GoogleAdsHelperError(f"Campaign {cap_id} không có campaign_budget.")
    old_amount = _micros_to_currency(getattr(rows[0].campaign_budget, "amount_micros", None))

    budget_service = client.get_service("CampaignBudgetService")
    op = client.get_type("CampaignBudgetOperation")
    op.update.resource_name = budget_rn
    op.update.amount_micros = _currency_to_micros(float(daily_budget))
    op.update_mask.CopyFrom(FieldMask(paths=["amount_micros"]))
    try:
        budget_service.mutate_campaign_budgets(customer_id=cid, operations=[op])
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(
            f"Google Ads API error updating campaign budget:\n{_format_googleads_exception(ex)}"
        ) from ex

    return UpdateCampaignBudgetResult(
        customer_id=cid,
        campaign_id=cap_id,
        budget_resource_name=budget_rn,
        old_daily_budget=old_amount,
        new_daily_budget=float(daily_budget),
    )


def list_recommendations_for_customer(
    client: GoogleAdsClient,
    customer_id: str,
    *,
    campaign_id: Optional[str] = None,
    recommendation_type: Optional[str] = None,
    include_dismissed: bool = False,
) -> List[RecommendationRow]:
    """
    Liệt kê đề xuất (Recommendations) hiện có trên tài khoản.
    resource_name dùng cho ads_dismiss_recommendations.
    """
    cid = normalize_google_ads_customer_id(customer_id)
    if not cid:
        raise GoogleAdsHelperError("customer_id hợp lệ là bắt buộc.")

    where_parts: List[str] = []
    if not include_dismissed:
        where_parts.append("recommendation.dismissed = FALSE")

    cap_id = str(campaign_id or "").strip().replace("-", "")
    if cap_id:
        if not cap_id.isdigit():
            raise GoogleAdsHelperError("campaign_id không hợp lệ.")
        where_parts.append(f"campaign.id = {cap_id}")

    type_raw = (recommendation_type or "").strip().upper()
    if type_raw:
        # Cho phép CSV hoặc một type
        types = [p.strip().upper() for p in type_raw.split(",") if p.strip()]
        if len(types) == 1:
            where_parts.append(f"recommendation.type = {types[0]}")
        elif types:
            where_parts.append("recommendation.type IN (" + ", ".join(types) + ")")

    where_sql = ("\n        WHERE " + "\n          AND ".join(where_parts)) if where_parts else ""

    ga_service = client.get_service("GoogleAdsService")
    query = f"""
        SELECT
          customer.id,
          recommendation.resource_name,
          recommendation.type,
          recommendation.campaign,
          recommendation.ad_group,
          recommendation.dismissed
        FROM recommendation
        {where_sql}
    """.strip()

    rows: List[RecommendationRow] = []
    try:
        stream = ga_service.search_stream(customer_id=cid, query=query)
        for batch in stream:
            for r in batch.results:
                rec = r.recommendation
                rn = str(rec.resource_name or "")
                camp_rn = str(getattr(rec, "campaign", "") or "")
                ag_rn = str(getattr(rec, "ad_group", "") or "")
                rows.append(
                    RecommendationRow(
                        customer_id=str(r.customer.id),
                        resource_name=rn,
                        recommendation_id=_resource_tail_id(rn),
                        type=_proto_enum_name(getattr(rec, "type_", None)),
                        campaign_id=_resource_tail_id(camp_rn) if camp_rn else "",
                        ad_group_id=_resource_tail_id(ag_rn) if ag_rn else "",
                        dismissed=bool(getattr(rec, "dismissed", False)),
                    )
                )
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(
            f"Google Ads API error listing recommendations for {cid}:\n{_format_googleads_exception(ex)}"
        ) from ex
    except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
        raise GoogleAdsHelperError(f"Transport error for customer {cid}: {ex}") from ex

    rows.sort(key=lambda x: (x.type, x.campaign_id, x.recommendation_id))
    return rows


def _optional_double(msg: Any, field: str) -> Optional[float]:
    try:
        if field not in msg:
            return None
    except TypeError:
        pass
    value = getattr(msg, field, None)
    return float(value) if value is not None else None


def _score_percent(score: Optional[float]) -> Optional[float]:
    return round(score * 100, 1) if score is not None else None


def get_optimization_score(
    client: GoogleAdsClient,
    customer_id: str,
    *,
    campaign_id: Optional[str] = None,
    include_paused: bool = True,
) -> OptimizationScoreResult:
    """
    Đọc Optimization score (0–1, kèm %) của tài khoản và từng campaign chưa xóa.
    Campaign không đủ điều kiện có điểm (vd không hỗ trợ / thiếu dữ liệu) trả optimization_score = None.
    """
    cid = normalize_google_ads_customer_id(customer_id)
    if not cid:
        raise GoogleAdsHelperError("customer_id hợp lệ là bắt buộc.")

    cap_id = str(campaign_id or "").strip().replace("-", "")
    if cap_id and not cap_id.isdigit():
        raise GoogleAdsHelperError("campaign_id không hợp lệ.")

    where_parts = ["campaign.status != REMOVED"]
    if not include_paused:
        where_parts.append("campaign.status = ENABLED")
    if cap_id:
        where_parts.append(f"campaign.id = {cap_id}")

    ga_service = client.get_service("GoogleAdsService")
    customer_q = """
        SELECT
          customer.id,
          customer.descriptive_name,
          customer.optimization_score,
          customer.optimization_score_weight
        FROM customer
        LIMIT 1
    """.strip()
    campaign_q = f"""
        SELECT
          campaign.id,
          campaign.name,
          campaign.status,
          campaign.advertising_channel_type,
          campaign.optimization_score
        FROM campaign
        WHERE {" AND ".join(where_parts)}
    """.strip()

    try:
        cust_rows = list(ga_service.search(customer_id=cid, query=customer_q))
        campaigns: List[CampaignOptimizationScoreRow] = []
        for batch in ga_service.search_stream(customer_id=cid, query=campaign_q):
            for r in batch.results:
                camp = r.campaign
                score = _optional_double(camp, "optimization_score")
                campaigns.append(
                    CampaignOptimizationScoreRow(
                        campaign_id=str(camp.id),
                        campaign_name=str(camp.name or ""),
                        status=_proto_enum_name(getattr(camp, "status", None)),
                        advertising_channel_type=_proto_enum_name(
                            getattr(camp, "advertising_channel_type", None)
                        ),
                        optimization_score=score,
                        optimization_score_percent=_score_percent(score),
                    )
                )
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(
            f"Google Ads API error reading optimization score for {cid}:\n{_format_googleads_exception(ex)}"
        ) from ex
    except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
        raise GoogleAdsHelperError(f"Transport error for customer {cid}: {ex}") from ex

    cust = cust_rows[0].customer if cust_rows else None
    cust_score = _optional_double(cust, "optimization_score") if cust is not None else None
    cust_weight = _optional_double(cust, "optimization_score_weight") if cust is not None else None

    campaigns.sort(
        key=lambda x: (
            x.optimization_score is None,
            x.optimization_score if x.optimization_score is not None else 0.0,
            x.campaign_name,
        )
    )
    return OptimizationScoreResult(
        customer_id=cid,
        descriptive_name=str(getattr(cust, "descriptive_name", "") or "") if cust is not None else "",
        optimization_score=cust_score,
        optimization_score_percent=_score_percent(cust_score),
        optimization_score_weight=cust_weight,
        campaigns=tuple(campaigns),
    )


def dismiss_recommendations(
    client: GoogleAdsClient,
    customer_id: str,
    resource_names: Iterable[str],
    *,
    partial_failure: bool = True,
) -> DismissRecommendationsResult:
    """
    Bỏ qua (dismiss) một hoặc nhiều đề xuất.
    Truyền resource_name đầy đủ (customers/.../recommendations/...) hoặc chỉ recommendation_id.
    Tối đa 100 thao tác / request (API limit) — hàm tự chia batch.
    """
    cid = normalize_google_ads_customer_id(customer_id)
    if not cid:
        raise GoogleAdsHelperError("customer_id hợp lệ là bắt buộc.")

    recommendation_service = client.get_service("RecommendationService")
    resolved: List[str] = []
    seen: set[str] = set()
    for raw in resource_names:
        s = str(raw or "").strip()
        if not s:
            continue
        if s.startswith("customers/"):
            rn = s
        else:
            rid = "".join(ch for ch in s if ch.isdigit())
            if not rid:
                raise GoogleAdsHelperError(f"recommendation resource_name/id không hợp lệ: {raw!r}")
            rn = recommendation_service.recommendation_path(cid, rid)
        if rn not in seen:
            seen.add(rn)
            resolved.append(rn)

    if not resolved:
        raise GoogleAdsHelperError("Cần ít nhất một recommendation resource_name hoặc id.")

    dismissed: List[str] = []
    try:
        for i in range(0, len(resolved), 100):
            chunk = resolved[i : i + 100]
            request = client.get_type("DismissRecommendationRequest")
            request.customer_id = cid
            request.partial_failure = bool(partial_failure)
            for rn in chunk:
                if hasattr(request, "DismissRecommendationOperation"):
                    op = request.DismissRecommendationOperation()
                    op.resource_name = rn
                    request.operations.append(op)
                else:
                    op = request.operations.add()
                    op.resource_name = rn
            response = recommendation_service.dismiss_recommendation(request=request)
            for result in response.results:
                rn_out = str(getattr(result, "resource_name", "") or "")
                if rn_out:
                    dismissed.append(rn_out)
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(
            f"Google Ads API error dismissing recommendations:\n{_format_googleads_exception(ex)}"
        ) from ex
    except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
        raise GoogleAdsHelperError(f"Transport error for customer {cid}: {ex}") from ex

    return DismissRecommendationsResult(
        customer_id=cid,
        dismissed_count=len(dismissed),
        resource_names=tuple(dismissed),
    )


def dismiss_all_recommendations(
    client: GoogleAdsClient,
    customer_id: str,
    *,
    partial_failure: bool = True,
) -> DismissRecommendationsResult:
    """Lấy mọi đề xuất chưa dismiss rồi bỏ qua hết."""
    cid = normalize_google_ads_customer_id(customer_id)
    rows = list_recommendations_for_customer(client, cid, include_dismissed=False)
    names = [r.resource_name for r in rows if r.resource_name and not r.dismissed]
    if not names:
        return DismissRecommendationsResult(customer_id=cid, dismissed_count=0, resource_names=())
    return dismiss_recommendations(client, cid, names, partial_failure=partial_failure)


def update_keyword_bids(
    client: GoogleAdsClient,
    customer_id: str,
    ad_group_id: str,
    keywords: Iterable[Dict[str, Any]],
) -> UpdateKeywordBidsResult:
    """
    Cập nhật bid/status keyword trong ad group.
    Mỗi phần tử: {criterion_id} hoặc {text, match_type}, và tuỳ chọn cpc_bid, status.
    """
    cid = normalize_google_ads_customer_id(customer_id)
    ag_id = str(ad_group_id or "").strip().replace("-", "")
    if not cid or not ag_id.isdigit():
        raise GoogleAdsHelperError("customer_id và ad_group_id hợp lệ là bắt buộc.")

    specs = [dict(x) for x in keywords if isinstance(x, dict)]
    if not specs:
        raise GoogleAdsHelperError("Cần mảng keywords với criterion_id hoặc text.")

    use_manual = _campaign_is_manual_cpc(client, cid, _ad_group_campaign_id(client, cid, ag_id))
    ad_group_criterion_service = client.get_service("AdGroupCriterionService")
    ops = []
    resource_names: List[str] = []

    for spec in specs:
        crit_id = _resolve_keyword_criterion_id(client, cid, ag_id, spec)
        resource_name = ad_group_criterion_service.ad_group_criterion_path(cid, ag_id, crit_id)
        op = client.get_type("AdGroupCriterionOperation")
        crit = op.update
        crit.resource_name = resource_name
        mask_paths: List[str] = []

        cpc_raw = spec.get("cpc_bid", spec.get("default_cpc"))
        if cpc_raw not in (None, "", 0, "0"):
            if not use_manual:
                raise GoogleAdsHelperError(
                    f"Campaign auto-bid — không set cpc_bid cho keyword {crit_id}."
                )
            crit.cpc_bid_micros = _currency_to_micros(float(cpc_raw))
            mask_paths.append("cpc_bid_micros")

        st_raw = spec.get("status")
        if st_raw:
            crit.status = _parse_criterion_status(client, str(st_raw))
            mask_paths.append("status")

        if not mask_paths:
            raise GoogleAdsHelperError(
                f"Keyword {crit_id}: cần ít nhất cpc_bid hoặc status để cập nhật."
            )
        op.update_mask.CopyFrom(FieldMask(paths=mask_paths))
        ops.append(op)
        resource_names.append(resource_name)

    try:
        ad_group_criterion_service.mutate_ad_group_criteria(customer_id=cid, operations=ops)
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(
            f"Google Ads API error updating keywords:\n{_format_googleads_exception(ex)}"
        ) from ex

    return UpdateKeywordBidsResult(
        customer_id=cid,
        ad_group_id=ag_id,
        updated_count=len(resource_names),
        resource_names=tuple(resource_names),
    )


def remove_keywords_from_ad_group(
    client: GoogleAdsClient,
    customer_id: str,
    ad_group_id: str,
    keywords: Iterable[Dict[str, Any]],
) -> RemoveKeywordsResult:
    """
    Xóa keyword khỏi ad group (REMOVE criterion).
    Mỗi phần tử: {criterion_id} hoặc {text, match_type}.
    """
    cid = normalize_google_ads_customer_id(customer_id)
    ag_id = str(ad_group_id or "").strip().replace("-", "")
    if not cid or not ag_id.isdigit():
        raise GoogleAdsHelperError("customer_id và ad_group_id hợp lệ là bắt buộc.")

    specs = [dict(x) for x in keywords if isinstance(x, dict)]
    if not specs:
        raise GoogleAdsHelperError("Cần mảng keywords với criterion_id hoặc text.")

    ad_group_criterion_service = client.get_service("AdGroupCriterionService")
    ops = []
    resource_names: List[str] = []
    seen: set[str] = set()

    for spec in specs:
        crit_id = _resolve_keyword_criterion_id(client, cid, ag_id, spec)
        resource_name = ad_group_criterion_service.ad_group_criterion_path(cid, ag_id, crit_id)
        if resource_name in seen:
            continue
        seen.add(resource_name)
        op = client.get_type("AdGroupCriterionOperation")
        op.remove = resource_name
        ops.append(op)
        resource_names.append(resource_name)

    if not ops:
        raise GoogleAdsHelperError("Không có keyword hợp lệ để xóa.")

    try:
        ad_group_criterion_service.mutate_ad_group_criteria(customer_id=cid, operations=ops)
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(
            f"Google Ads API error removing keywords:\n{_format_googleads_exception(ex)}"
        ) from ex

    return RemoveKeywordsResult(
        customer_id=cid,
        ad_group_id=ag_id,
        removed_count=len(resource_names),
        resource_names=tuple(resource_names),
    )


def list_keyword_status_for_customer(
    client: GoogleAdsClient,
    customer_ids: Iterable[str],
    *,
    ad_group_id: Optional[str] = None,
    campaign_id: Optional[str] = None,
) -> List[KeywordStatusRow]:
    """
    Snapshot trạng thái keyword + CPC tối đa + ước tính first-page / top-of-page.
    Không dùng segments.date — cấu hình & ước tính hiện hành (như cột Trạng thái trên UI).
    """
    ga_service = client.get_service("GoogleAdsService")
    where_extra = ""
    ag_filter = str(ad_group_id or "").strip().replace("-", "")
    cap_filter = str(campaign_id or "").strip().replace("-", "")
    if ag_filter.isdigit():
        where_extra += f"\n          AND ad_group.id = {ag_filter}"
    if cap_filter.isdigit():
        where_extra += f"\n          AND campaign.id = {cap_filter}"

    query = f"""
        SELECT
          customer.id,
          customer.descriptive_name,
          campaign.id,
          campaign.name,
          ad_group.id,
          ad_group.name,
          ad_group_criterion.criterion_id,
          ad_group_criterion.keyword.text,
          ad_group_criterion.keyword.match_type,
          ad_group_criterion.status,
          ad_group_criterion.primary_status,
          ad_group_criterion.primary_status_reasons,
          ad_group_criterion.cpc_bid_micros,
          ad_group_criterion.effective_cpc_bid_micros,
          ad_group_criterion.position_estimates.first_page_cpc_micros,
          ad_group_criterion.position_estimates.top_of_page_cpc_micros,
          ad_group_criterion.position_estimates.first_position_cpc_micros
        FROM ad_group_criterion
        WHERE ad_group_criterion.type = KEYWORD
          AND ad_group_criterion.negative = FALSE
          AND ad_group_criterion.status != REMOVED
          AND campaign.status != REMOVED
          AND ad_group.status != REMOVED{where_extra}
    """.strip()

    out: List[KeywordStatusRow] = []
    for cid in customer_ids:
        cid = str(cid).strip().replace("-", "")
        if not cid:
            continue
        try:
            stream = ga_service.search_stream(customer_id=cid, query=query)
            for batch in stream:
                for r in batch.results:
                    crit = r.ad_group_criterion
                    reasons_raw = getattr(crit, "primary_status_reasons", None) or []
                    reasons: Tuple[str, ...] = tuple(
                        name
                        for x in reasons_raw
                        for name in [_proto_enum_name(x)]
                        if name and name not in ("UNSPECIFIED", "UNKNOWN")
                    )
                    primary = _proto_enum_name(getattr(crit, "primary_status", None))
                    # Một số bản client map LIMITED → UNKNOWN; suy ra từ reason cho khớp UI.
                    if primary in ("", "UNKNOWN", "UNSPECIFIED") and (
                        "AD_GROUP_CRITERION_BELOW_FIRST_PAGE_BID" in reasons
                    ):
                        primary = "LIMITED"
                    pe = getattr(crit, "position_estimates", None)
                    out.append(
                        KeywordStatusRow(
                            customer_id=str(r.customer.id),
                            customer_name=str(r.customer.descriptive_name or ""),
                            campaign_id=str(r.campaign.id),
                            campaign_name=str(r.campaign.name or ""),
                            ad_group_id=str(r.ad_group.id),
                            ad_group_name=str(r.ad_group.name or ""),
                            criterion_id=str(crit.criterion_id),
                            keyword_text=str(crit.keyword.text or ""),
                            match_type=_proto_enum_name(getattr(crit.keyword, "match_type", None)),
                            status=_proto_enum_name(getattr(crit, "status", None)),
                            primary_status=primary,
                            primary_status_reasons=reasons,
                            cpc_bid=_micros_to_currency(getattr(crit, "cpc_bid_micros", None)),
                            effective_cpc_bid=_micros_to_currency(getattr(crit, "effective_cpc_bid_micros", None)),
                            first_page_cpc=_micros_to_currency(
                                getattr(pe, "first_page_cpc_micros", None) if pe is not None else None
                            ),
                            top_of_page_cpc=_micros_to_currency(
                                getattr(pe, "top_of_page_cpc_micros", None) if pe is not None else None
                            ),
                            first_position_cpc=_micros_to_currency(
                                getattr(pe, "first_position_cpc_micros", None) if pe is not None else None
                            ),
                        )
                    )
        except GoogleAdsException as ex:
            raise GoogleAdsHelperError(
                f"Google Ads API error listing keyword status for {cid}:\n{_format_googleads_exception(ex)}"
            ) from ex
        except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
            raise GoogleAdsHelperError(f"Transport error for customer {cid}: {ex}") from ex

    out.sort(
        key=lambda x: (
            (x.customer_name or "").lower(),
            (x.campaign_name or "").lower(),
            (x.ad_group_name or "").lower(),
            (x.keyword_text or "").lower(),
        )
    )
    return out


def get_ad_group_metrics_for_date_range(
    client: GoogleAdsClient,
    customer_ids: Iterable[str],
    date_range: str = "YESTERDAY",
    *,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
) -> List[AdGroupPeriodMetricsRow]:
    df = resolve_mcp_date_filter(date_range=date_range, start_date=start_date, end_date=end_date)
    ga_service = client.get_service("GoogleAdsService")
    query = f"""
        SELECT
          customer.id,
          customer.descriptive_name,
          campaign.id,
          campaign.name,
          ad_group.id,
          ad_group.name,
          metrics.clicks,
          metrics.impressions,
          metrics.cost_micros,
          metrics.conversions
        FROM ad_group
        WHERE segments.date {df.gaql_predicate}
    """.strip()

    out: List[AdGroupPeriodMetricsRow] = []
    for cid in customer_ids:
        cid = str(cid).strip().replace("-", "")
        if not cid:
            continue
        acc: Dict[str, Dict[str, Any]] = {}
        try:
            stream = ga_service.search_stream(customer_id=cid, query=query)
            for batch in stream:
                for r in batch.results:
                    ag_id = str(r.ad_group.id)
                    if ag_id not in acc:
                        acc[ag_id] = {
                            "customer_id": str(r.customer.id),
                            "customer_name": str(r.customer.descriptive_name or ""),
                            "campaign_id": str(r.campaign.id),
                            "campaign_name": str(r.campaign.name or ""),
                            "ad_group_name": str(r.ad_group.name or ""),
                            "clicks": 0,
                            "impressions": 0,
                            "cost_micros": 0,
                            "conversions": 0.0,
                        }
                    a = acc[ag_id]
                    a["clicks"] += int(r.metrics.clicks or 0)
                    a["impressions"] += int(r.metrics.impressions or 0)
                    a["cost_micros"] += int(r.metrics.cost_micros or 0)
                    a["conversions"] += float(r.metrics.conversions or 0.0)
            for ag_id, a in acc.items():
                cost = a["cost_micros"] / 1_000_000.0
                conv = float(a["conversions"])
                out.append(
                    AdGroupPeriodMetricsRow(
                        customer_id=a["customer_id"],
                        customer_name=a["customer_name"],
                        campaign_id=a["campaign_id"],
                        campaign_name=a["campaign_name"],
                        ad_group_id=ag_id,
                        ad_group_name=a["ad_group_name"],
                        date_range=df.label,
                        clicks=int(a["clicks"]),
                        impressions=int(a["impressions"]),
                        cost=float(cost),
                        conversions=conv,
                        cpa=_cpa_from_cost_and_conversions(cost, conv),
                    )
                )
        except GoogleAdsException as ex:
            raise GoogleAdsHelperError(
                f"Google Ads API error (ad_group) for customer {cid}:\n{_format_googleads_exception(ex)}"
            ) from ex
        except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
            raise GoogleAdsHelperError(f"Transport error for customer {cid}: {ex}") from ex

    out.sort(
        key=lambda x: (
            (x.campaign_name or "").lower(),
            (x.ad_group_name or "").lower(),
            x.ad_group_id,
        )
    )
    return out


def get_ad_performance_for_date_range(
    client: GoogleAdsClient,
    customer_ids: Iterable[str],
    date_range: str = "YESTERDAY",
    *,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
) -> List[AdPeriodMetricsRow]:
    """Metrics theo từng ad (ad_group_ad), gộp kỳ (sắp xếp theo cost giảm dần)."""
    df = resolve_mcp_date_filter(date_range=date_range, start_date=start_date, end_date=end_date)

    ga_service = client.get_service("GoogleAdsService")
    query = f"""
        SELECT
          customer.id,
          customer.descriptive_name,
          campaign.id,
          campaign.name,
          ad_group.id,
          ad_group.name,
          ad_group_ad.ad.id,
          ad_group_ad.ad.name,
          ad_group_ad.ad.type,
          metrics.clicks,
          metrics.impressions,
          metrics.cost_micros,
          metrics.conversions
        FROM ad_group_ad
        WHERE segments.date {df.gaql_predicate}
          AND ad_group_ad.status = ENABLED
    """.strip()

    out: List[AdPeriodMetricsRow] = []
    for cid in customer_ids:
        cid = str(cid).strip().replace("-", "")
        if not cid:
            continue
        acc: Dict[Tuple[str, str, str], Dict[str, Any]] = {}
        try:
            stream = ga_service.search_stream(customer_id=cid, query=query)
            for batch in stream:
                for r in batch.results:
                    cap_id = str(r.campaign.id)
                    ag_id = str(r.ad_group.id)
                    ad = r.ad_group_ad.ad
                    ad_id = str(ad.id) if getattr(ad, "id", None) else ""
                    key = (cap_id, ag_id, ad_id)
                    ad_name = str(getattr(ad, "name", "") or "")
                    ad_type = _proto_enum_name(getattr(ad, "type_", None))
                    if key not in acc:
                        acc[key] = {
                            "customer_id": str(r.customer.id),
                            "customer_name": str(r.customer.descriptive_name or ""),
                            "campaign_name": str(r.campaign.name or ""),
                            "ad_group_name": str(r.ad_group.name or ""),
                            "ad_name": ad_name,
                            "ad_type": ad_type,
                            "clicks": 0,
                            "impressions": 0,
                            "cost_micros": 0,
                            "conversions": 0.0,
                        }
                    a = acc[key]
                    a["clicks"] += int(r.metrics.clicks or 0)
                    a["impressions"] += int(r.metrics.impressions or 0)
                    a["cost_micros"] += int(r.metrics.cost_micros or 0)
                    a["conversions"] += float(r.metrics.conversions or 0.0)
            ranked = sorted(acc.items(), key=lambda kv: kv[1]["cost_micros"], reverse=True)
            for (cap_id, ag_id, ad_id), a in ranked:
                cost = a["cost_micros"] / 1_000_000.0
                conv = float(a["conversions"])
                out.append(
                    AdPeriodMetricsRow(
                        customer_id=a["customer_id"],
                        customer_name=a["customer_name"],
                        campaign_id=cap_id,
                        campaign_name=a["campaign_name"],
                        ad_group_id=ag_id,
                        ad_group_name=a["ad_group_name"],
                        ad_id=ad_id,
                        ad_name=a["ad_name"],
                        ad_type=a["ad_type"],
                        date_range=df.label,
                        clicks=int(a["clicks"]),
                        impressions=int(a["impressions"]),
                        cost=float(cost),
                        conversions=conv,
                        cpa=_cpa_from_cost_and_conversions(cost, conv),
                    )
                )
        except GoogleAdsException as ex:
            raise GoogleAdsHelperError(
                f"Google Ads API error (ad_group_ad) for customer {cid}:\n{_format_googleads_exception(ex)}"
            ) from ex
        except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
            raise GoogleAdsHelperError(f"Transport error for customer {cid}: {ex}") from ex

    out.sort(key=lambda x: ((x.campaign_name or "").lower(), (x.ad_group_name or "").lower(), x.ad_id))
    return out


def get_keyword_quality_scores_for_date_range(
    client: GoogleAdsClient,
    customer_ids: Iterable[str],
    date_range: str = "YESTERDAY",
    *,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
) -> List[KeywordQualityPeriodRow]:
    """
    Quality score lịch sử (keyword_view + segments.date).
    Với mỗi keyword lấy bản ghi có segments.date mới nhất trong kỳ.
    """
    df = resolve_mcp_date_filter(date_range=date_range, start_date=start_date, end_date=end_date)
    ga_service = client.get_service("GoogleAdsService")
    query = f"""
        SELECT
          segments.date,
          customer.id,
          campaign.id,
          campaign.name,
          ad_group.id,
          ad_group.name,
          ad_group_criterion.criterion_id,
          ad_group_criterion.keyword.text,
          ad_group_criterion.keyword.match_type,
          metrics.historical_quality_score,
          metrics.historical_creative_quality_score,
          metrics.historical_landing_page_quality_score
        FROM keyword_view
        WHERE segments.date {df.gaql_predicate}
    """.strip()

    out: List[KeywordQualityPeriodRow] = []
    for cid in customer_ids:
        cid = str(cid).strip().replace("-", "")
        if not cid:
            continue
        best: Dict[Tuple[str, str, str], Dict[str, Any]] = {}
        try:
            stream = ga_service.search_stream(customer_id=cid, query=query)
            for batch in stream:
                for r in batch.results:
                    cap_id = str(r.campaign.id)
                    ag_id = str(r.ad_group.id)
                    crit_id = str(r.ad_group_criterion.criterion_id)
                    key = (cap_id, ag_id, crit_id)
                    seg_date = str(r.segments.date) if r.segments.date else ""
                    prev = best.get(key)
                    if prev is None or seg_date > prev["segment_date"]:
                        best[key] = {
                            "segment_date": seg_date,
                            "customer_id": str(r.customer.id),
                            "campaign_name": str(r.campaign.name or ""),
                            "ad_group_name": str(r.ad_group.name or ""),
                            "keyword_text": str(r.ad_group_criterion.keyword.text or ""),
                            "match_type": _proto_enum_name(getattr(r.ad_group_criterion.keyword, "match_type", None)),
                            "hq": _proto_enum_name(getattr(r.metrics, "historical_quality_score", None)),
                            "hc": _proto_enum_name(getattr(r.metrics, "historical_creative_quality_score", None)),
                            "hl": _proto_enum_name(getattr(r.metrics, "historical_landing_page_quality_score", None)),
                        }
            for (cap_id, ag_id, crit_id), b in best.items():
                out.append(
                    KeywordQualityPeriodRow(
                        customer_id=b["customer_id"],
                        campaign_id=cap_id,
                        campaign_name=b["campaign_name"],
                        ad_group_id=ag_id,
                        ad_group_name=b["ad_group_name"],
                        criterion_id=crit_id,
                        keyword_text=b["keyword_text"],
                        match_type=b["match_type"],
                        date_range=df.label,
                        latest_segment_date=b["segment_date"],
                        historical_quality_score=b["hq"],
                        historical_creative_quality_score=b["hc"],
                        historical_landing_page_quality_score=b["hl"],
                    )
                )
        except GoogleAdsException as ex:
            raise GoogleAdsHelperError(
                f"Google Ads API error (keyword quality) for customer {cid}:\n{_format_googleads_exception(ex)}"
            ) from ex
        except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
            raise GoogleAdsHelperError(f"Transport error for customer {cid}: {ex}") from ex

    out.sort(
        key=lambda x: (
            (x.campaign_name or "").lower(),
            (x.ad_group_name or "").lower(),
            (x.keyword_text or "").lower(),
        )
    )
    return out


def get_audience_performance_for_date_range(
    client: GoogleAdsClient,
    customer_ids: Iterable[str],
    date_range: str = "YESTERDAY",
    *,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
) -> List[AudiencePeriodMetricsRow]:
    df = resolve_mcp_date_filter(date_range=date_range, start_date=start_date, end_date=end_date)

    ga_service = client.get_service("GoogleAdsService")
    query = f"""
        SELECT
          customer.id,
          campaign.id,
          campaign.name,
          ad_group.id,
          ad_group.name,
          ad_group_criterion.criterion_id,
          ad_group_criterion.display_name,
          ad_group_criterion.type,
          metrics.clicks,
          metrics.impressions,
          metrics.cost_micros,
          metrics.conversions
        FROM ad_group_audience_view
        WHERE segments.date {df.gaql_predicate}
    """.strip()

    out: List[AudiencePeriodMetricsRow] = []
    for cid in customer_ids:
        cid = str(cid).strip().replace("-", "")
        if not cid:
            continue
        acc: Dict[Tuple[str, str, str], Dict[str, Any]] = {}
        try:
            stream = ga_service.search_stream(customer_id=cid, query=query)
            for batch in stream:
                for r in batch.results:
                    cap_id = str(r.campaign.id)
                    ag_id = str(r.ad_group.id)
                    crit_id = str(r.ad_group_criterion.criterion_id)
                    key = (cap_id, ag_id, crit_id)
                    if key not in acc:
                        acc[key] = {
                            "customer_id": str(r.customer.id),
                            "campaign_name": str(r.campaign.name or ""),
                            "ad_group_name": str(r.ad_group.name or ""),
                            "display_name": str(r.ad_group_criterion.display_name or ""),
                            "crit_type": _proto_enum_name(getattr(r.ad_group_criterion, "type_", None)),
                            "clicks": 0,
                            "impressions": 0,
                            "cost_micros": 0,
                            "conversions": 0.0,
                        }
                    a = acc[key]
                    a["clicks"] += int(r.metrics.clicks or 0)
                    a["impressions"] += int(r.metrics.impressions or 0)
                    a["cost_micros"] += int(r.metrics.cost_micros or 0)
                    a["conversions"] += float(r.metrics.conversions or 0.0)
            ranked = sorted(acc.items(), key=lambda kv: kv[1]["cost_micros"], reverse=True)
            for (cap_id, ag_id, crit_id), a in ranked:
                cost = a["cost_micros"] / 1_000_000.0
                conv = float(a["conversions"])
                out.append(
                    AudiencePeriodMetricsRow(
                        customer_id=a["customer_id"],
                        campaign_id=cap_id,
                        campaign_name=a["campaign_name"],
                        ad_group_id=ag_id,
                        ad_group_name=a["ad_group_name"],
                        criterion_id=crit_id,
                        audience_display_name=a["display_name"],
                        criterion_type=a["crit_type"],
                        date_range=df.label,
                        clicks=int(a["clicks"]),
                        impressions=int(a["impressions"]),
                        cost=float(cost),
                        conversions=conv,
                        cpa=_cpa_from_cost_and_conversions(cost, conv),
                    )
                )
        except GoogleAdsException as ex:
            raise GoogleAdsHelperError(
                f"Google Ads API error (ad_group_audience_view) for customer {cid}:\n{_format_googleads_exception(ex)}"
            ) from ex
        except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
            raise GoogleAdsHelperError(f"Transport error for customer {cid}: {ex}") from ex

    out.sort(key=lambda x: ((x.campaign_name or "").lower(), (x.audience_display_name or "").lower()))
    return out


def get_asset_performance_for_date_range(
    client: GoogleAdsClient,
    customer_ids: Iterable[str],
    date_range: str = "YESTERDAY",
    *,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
) -> List[AssetPeriodMetricsRow]:
    df = resolve_mcp_date_filter(date_range=date_range, start_date=start_date, end_date=end_date)

    ga_service = client.get_service("GoogleAdsService")
    query = f"""
        SELECT
          customer.id,
          campaign.id,
          campaign.name,
          asset_group.id,
          asset_group.name,
          asset.id,
          asset.name,
          asset.type,
          metrics.clicks,
          metrics.impressions,
          metrics.cost_micros,
          metrics.conversions
        FROM asset_group_asset
        WHERE segments.date {df.gaql_predicate}
    """.strip()

    out: List[AssetPeriodMetricsRow] = []
    for cid in customer_ids:
        cid = str(cid).strip().replace("-", "")
        if not cid:
            continue
        acc: Dict[Tuple[str, str, str], Dict[str, Any]] = {}
        try:
            stream = ga_service.search_stream(customer_id=cid, query=query)
            for batch in stream:
                for r in batch.results:
                    cap_id = str(r.campaign.id)
                    agroup_id = str(r.asset_group.id)
                    asset_id = str(r.asset.id)
                    key = (cap_id, agroup_id, asset_id)
                    if key not in acc:
                        acc[key] = {
                            "customer_id": str(r.customer.id),
                            "campaign_name": str(r.campaign.name or ""),
                            "asset_group_name": str(r.asset_group.name or ""),
                            "asset_name": str(r.asset.name or ""),
                            "asset_type": _proto_enum_name(getattr(r.asset, "type_", None)),
                            "clicks": 0,
                            "impressions": 0,
                            "cost_micros": 0,
                            "conversions": 0.0,
                        }
                    a = acc[key]
                    a["clicks"] += int(r.metrics.clicks or 0)
                    a["impressions"] += int(r.metrics.impressions or 0)
                    a["cost_micros"] += int(r.metrics.cost_micros or 0)
                    a["conversions"] += float(r.metrics.conversions or 0.0)
            ranked = sorted(acc.items(), key=lambda kv: kv[1]["cost_micros"], reverse=True)
            for (cap_id, agroup_id, asset_id), a in ranked:
                cost = a["cost_micros"] / 1_000_000.0
                conv = float(a["conversions"])
                out.append(
                    AssetPeriodMetricsRow(
                        customer_id=a["customer_id"],
                        campaign_id=cap_id,
                        campaign_name=a["campaign_name"],
                        asset_group_id=agroup_id,
                        asset_group_name=a["asset_group_name"],
                        asset_id=asset_id,
                        asset_name=a["asset_name"],
                        asset_type=a["asset_type"],
                        date_range=df.label,
                        clicks=int(a["clicks"]),
                        impressions=int(a["impressions"]),
                        cost=float(cost),
                        conversions=conv,
                        cpa=_cpa_from_cost_and_conversions(cost, conv),
                    )
                )
        except GoogleAdsException as ex:
            raise GoogleAdsHelperError(
                f"Google Ads API error (asset_group_asset) for customer {cid}:\n{_format_googleads_exception(ex)}"
            ) from ex
        except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
            raise GoogleAdsHelperError(f"Transport error for customer {cid}: {ex}") from ex

    out.sort(key=lambda x: ((x.campaign_name or "").lower(), (x.asset_group_name or "").lower(), x.asset_id))
    return out


def get_change_events_for_date_range(
    client: GoogleAdsClient,
    customer_ids: Iterable[str],
    date_range: str = "YESTERDAY",
    *,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
) -> List[ChangeEventRow]:
    """
    Lịch sử thay đổi (change_event). Google chỉ lưu ~30 ngày; GAQL bắt buộc LIMIT (tối đa 10000).
    """
    df = resolve_mcp_date_filter(date_range=date_range, start_date=start_date, end_date=end_date)

    ga_service = client.get_service("GoogleAdsService")
    query = f"""
        SELECT
          change_event.change_date_time,
          change_event.change_resource_type,
          change_event.user_email,
          change_event.client_type,
          change_event.resource_name,
          change_event.changed_fields
        FROM change_event
        WHERE change_event.change_date_time {df.gaql_predicate}
        ORDER BY change_event.change_date_time DESC
        LIMIT {CHANGE_EVENT_GAQL_LIMIT}
    """.strip()

    out: List[ChangeEventRow] = []
    for cid in customer_ids:
        cid = str(cid).strip().replace("-", "")
        if not cid:
            continue
        try:
            stream = ga_service.search_stream(customer_id=cid, query=query)
            for batch in stream:
                for r in batch.results:
                    ce = r.change_event
                    cf = getattr(ce, "changed_fields", None)
                    changed = ""
                    if cf is not None:
                        paths = getattr(cf, "paths", None)
                        if paths:
                            changed = ",".join(str(p) for p in paths)
                        else:
                            changed = str(cf)
                    out.append(
                        ChangeEventRow(
                            change_date_time=str(ce.change_date_time or ""),
                            change_resource_type=_proto_enum_name(getattr(ce, "change_resource_type", None)),
                            user_email=str(ce.user_email or ""),
                            client_type=_proto_enum_name(getattr(ce, "client_type", None)),
                            resource_name=str(ce.resource_name or ""),
                            changed_fields=changed,
                        )
                    )
        except GoogleAdsException as ex:
            raise GoogleAdsHelperError(
                f"Google Ads API error (change_event) for customer {cid}:\n{_format_googleads_exception(ex)}"
            ) from ex
        except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
            raise GoogleAdsHelperError(f"Transport error for customer {cid}: {ex}") from ex
    return out


def get_auction_insights_for_campaigns(
    client: GoogleAdsClient,
    customer_ids: Iterable[str],
    date_range: str = "LAST_7_DAYS",
    *,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    campaign_id: Optional[str] = None,
) -> List[AuctionInsightRow]:
    """
    Search Auction Insights cấp campaign (GAQL `FROM campaign` + `segments.auction_insight_domain`).
    Cần quyền metric auction insight trên developer token / tài khoản.
    """
    df = resolve_mcp_auction_insight_date_filter(
        date_range=date_range, start_date=start_date, end_date=end_date
    )
    cap_filter = ""
    if campaign_id:
        cap_filter = f"\n          AND campaign.id = {int(campaign_id)}"

    ga_service = client.get_service("GoogleAdsService")
    query = f"""
        SELECT
          campaign.id,
          campaign.name,
          segments.auction_insight_domain,
          metrics.auction_insight_search_impression_share,
          metrics.auction_insight_search_overlap_rate,
          metrics.auction_insight_search_outranking_share,
          metrics.auction_insight_search_top_impression_percentage,
          metrics.auction_insight_search_absolute_top_impression_percentage,
          metrics.auction_insight_search_position_above_rate
        FROM campaign
        WHERE segments.date {df.gaql_predicate}
          AND campaign.advertising_channel_type = 'SEARCH'
          AND campaign.status = ENABLED{cap_filter}
    """.strip()

    out: List[AuctionInsightRow] = []
    for cid in customer_ids:
        cid = str(cid).strip().replace("-", "")
        if not cid:
            continue
        acc: Dict[Tuple[str, str], Dict[str, Any]] = {}
        try:
            stream = ga_service.search_stream(customer_id=cid, query=query)
            for batch in stream:
                for r in batch.results:
                    cap_id = str(r.campaign.id)
                    domain = str(r.segments.auction_insight_domain or "").strip()
                    key = (cap_id, domain)
                    row_rates = {
                        "impression_share": _optional_metric_rate(
                            r.metrics.auction_insight_search_impression_share
                        ),
                        "overlap_rate": _optional_metric_rate(r.metrics.auction_insight_search_overlap_rate),
                        "outranking_share": _optional_metric_rate(
                            r.metrics.auction_insight_search_outranking_share
                        ),
                        "top_impression_percentage": _optional_metric_rate(
                            r.metrics.auction_insight_search_top_impression_percentage
                        ),
                        "absolute_top_impression_percentage": _optional_metric_rate(
                            r.metrics.auction_insight_search_absolute_top_impression_percentage
                        ),
                        "position_above_rate": _optional_metric_rate(
                            r.metrics.auction_insight_search_position_above_rate
                        ),
                    }
                    if key not in acc:
                        acc[key] = {
                            "customer_id": cid,
                            "campaign_name": str(r.campaign.name or ""),
                            "n": 1,
                            **row_rates,
                        }
                    else:
                        a = acc[key]
                        a["n"] += 1
                        for k, v in row_rates.items():
                            if v is None:
                                continue
                            prev = a.get(k)
                            if prev is None:
                                a[k] = v
                            else:
                                a[k] = (prev * (a["n"] - 1) + v) / a["n"]
            for (cap_id, domain), a in acc.items():
                out.append(
                    AuctionInsightRow(
                        customer_id=cid,
                        campaign_id=cap_id,
                        campaign_name=a["campaign_name"],
                        display_domain=domain,
                        date_range=df.label,
                        impression_share=a.get("impression_share"),
                        overlap_rate=a.get("overlap_rate"),
                        outranking_share=a.get("outranking_share"),
                        top_impression_percentage=a.get("top_impression_percentage"),
                        absolute_top_impression_percentage=a.get("absolute_top_impression_percentage"),
                        position_above_rate=a.get("position_above_rate"),
                    )
                )
        except GoogleAdsException as ex:
            msg = _format_googleads_exception(ex)
            hint = ""
            if "auction_insight" in msg.lower() or "doesn't have access" in msg.lower():
                hint = (
                    " Gợi ý: metric Auction Insights có thể chưa được bật cho developer token / "
                    "tài khoản này (thử trên UI «Thông tin chuyên sâu về đấu giá» trước)."
                )
            raise GoogleAdsHelperError(
                f"Google Ads API error (auction insights) for customer {cid}:\n{msg}{hint}"
            ) from ex
        except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
            raise GoogleAdsHelperError(f"Transport error for customer {cid}: {ex}") from ex

    out.sort(
        key=lambda x: (
            (x.campaign_name or "").lower(),
            (x.display_domain or "").lower(),
            x.campaign_id,
        )
    )
    return out


def get_yesterday_customer_performance(
    client: GoogleAdsClient,
    customer_ids: Iterable[str],
) -> List[CustomerPerformanceRow]:
    """
    Uses GoogleAdsService.SearchStream to fetch yesterday's performance metrics per customer.

    GAQL notes:
    - `FROM customer` returns account-level aggregated metrics.
    - `segments.date DURING YESTERDAY` scopes the metrics to exactly yesterday.
    """
    period = get_customer_metrics_for_date_range(client, customer_ids, "YESTERDAY")
    return [
        CustomerPerformanceRow(
            customer_id=p.customer_id,
            customer_name=p.customer_name,
            clicks=p.clicks,
            impressions=p.impressions,
            cost=p.cost,
            conversions=p.conversions,
        )
        for p in period
    ]


def get_yesterday_campaign_performance(
    client: GoogleAdsClient,
    customer_ids: Iterable[str],
) -> List[CampaignPerformanceRow]:
    """
    Chỉ số ngày hôm qua theo từng chiến dịch (một dòng / campaign).

    GAQL:
    - `FROM campaign` + `segments.date DURING YESTERDAY` — metrics gắn với campaign + ngày.
    - Chỉ chiến dịch đang bật hoặc tạm dừng (bỏ REMOVED / không còn dùng).
    """
    period = get_campaign_metrics_for_date_range(client, customer_ids, "YESTERDAY")
    return [
        CampaignPerformanceRow(
            customer_id=p.customer_id,
            customer_name=p.customer_name,
            campaign_id=p.campaign_id,
            campaign_name=p.campaign_name,
            clicks=p.clicks,
            impressions=p.impressions,
            cost=p.cost,
            conversions=p.conversions,
        )
        for p in period
    ]


def list_campaigns_for_customers(
    client: GoogleAdsClient,
    customer_ids: Iterable[str],
) -> List[CampaignMetadataRow]:
    """
    Danh sách chiến dịch (ENABLED / PAUSED / …), bỏ REMOVED.
    """
    ga_service = client.get_service("GoogleAdsService")
    query = """
        SELECT
          customer.id,
          customer.descriptive_name,
          campaign.id,
          campaign.name,
          campaign.status,
          campaign.advertising_channel_type
        FROM campaign
        WHERE campaign.status != REMOVED
        ORDER BY campaign.name
    """.strip()

    rows: List[CampaignMetadataRow] = []
    for cid in customer_ids:
        cid = str(cid).strip().replace("-", "")
        if not cid:
            continue
        try:
            stream = ga_service.search_stream(customer_id=cid, query=query)
            for batch in stream:
                for r in batch.results:
                    st = r.campaign.status.name if r.campaign.status else ""
                    ch = (
                        r.campaign.advertising_channel_type.name
                        if r.campaign.advertising_channel_type
                        else ""
                    )
                    rows.append(
                        CampaignMetadataRow(
                            customer_id=str(r.customer.id),
                            customer_name=str(r.customer.descriptive_name or ""),
                            campaign_id=str(r.campaign.id),
                            campaign_name=str(r.campaign.name or ""),
                            status=st,
                            advertising_channel_type=ch,
                        )
                    )
        except GoogleAdsException as ex:
            raise GoogleAdsHelperError(
                f"Google Ads API error listing campaigns for customer {cid}:\n{_format_googleads_exception(ex)}"
            ) from ex
        except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
            raise GoogleAdsHelperError(f"Transport error for customer {cid}: {ex}") from ex

    rows.sort(
        key=lambda x: (
            (x.customer_name or "").lower(),
            (x.campaign_name or "").lower(),
            x.campaign_id,
        )
    )
    return rows


def _micros_to_currency(micros: Any) -> Optional[float]:
    if micros is None:
        return None
    try:
        v = int(micros)
    except (TypeError, ValueError):
        return None
    if v <= 0:
        return None
    return v / 1_000_000.0


def _target_cpa_from_campaign_proto(campaign: Any) -> Optional[float]:
    """Đọc target CPA từ scheme bidding gắn trực tiếp trên campaign."""
    for attr in (
        "maximize_conversions",
        "target_cpa",
    ):
        scheme = getattr(campaign, attr, None)
        if scheme is None:
            continue
        micros = getattr(scheme, "target_cpa_micros", None)
        val = _micros_to_currency(micros)
        if val is not None:
            return val
    return None


def _target_roas_from_campaign_proto(campaign: Any) -> Optional[float]:
    for attr in ("target_roas", "maximize_conversion_value"):
        scheme = getattr(campaign, attr, None)
        if scheme is None:
            continue
        roas = getattr(scheme, "target_roas", None)
        if roas is None:
            continue
        try:
            v = float(roas)
        except (TypeError, ValueError):
            continue
        if v > 0:
            return v
    return None


def _fetch_portfolio_bidding_targets(
    ga_service: Any,
    customer_id: str,
    resource_names: List[str],
) -> Dict[str, tuple[Optional[float], Optional[float]]]:
    """Tra target CPA/ROAS trên bidding_strategy (portfolio) theo resource name."""
    out: Dict[str, tuple[Optional[float], Optional[float]]] = {}
    ids: List[str] = []
    for rn in resource_names:
        s = str(rn or "").strip()
        if not s or s in out:
            continue
        prefix = "customers/" + customer_id + "/biddingStrategies/"
        if s.startswith(prefix):
            bid = s[len(prefix) :].split("/")[0]
            if bid.isdigit():
                ids.append(bid)
        elif "/biddingStrategies/" in s:
            bid = s.rsplit("/biddingStrategies/", 1)[-1].split("/")[0]
            if bid.isdigit():
                ids.append(bid)
    if not ids:
        return out
    id_list = ", ".join(sorted(set(ids)))
    query = f"""
        SELECT
          bidding_strategy.resource_name,
          bidding_strategy.target_cpa.target_cpa_micros,
          bidding_strategy.maximize_conversions.target_cpa_micros,
          bidding_strategy.target_roas.target_roas,
          bidding_strategy.maximize_conversion_value.target_roas
        FROM bidding_strategy
        WHERE bidding_strategy.id IN ({id_list})
    """.strip()
    try:
        stream = ga_service.search_stream(customer_id=customer_id, query=query)
        for batch in stream:
            for r in batch.results:
                bs = r.bidding_strategy
                rn = str(bs.resource_name or "")
                tcpa = _micros_to_currency(
                    getattr(getattr(bs, "target_cpa", None), "target_cpa_micros", None)
                ) or _micros_to_currency(
                    getattr(getattr(bs, "maximize_conversions", None), "target_cpa_micros", None)
                )
                troas = None
                for scheme_attr in ("target_roas", "maximize_conversion_value"):
                    scheme = getattr(bs, scheme_attr, None)
                    if scheme is None:
                        continue
                    raw = getattr(scheme, "target_roas", None)
                    if raw is not None:
                        try:
                            v = float(raw)
                            if v > 0:
                                troas = v
                                break
                        except (TypeError, ValueError):
                            pass
                out[rn] = (tcpa, troas)
    except GoogleAdsException:
        pass
    return out


def list_campaign_bidding_for_customers(
    client: GoogleAdsClient,
    customer_ids: Iterable[str],
) -> List[CampaignBiddingRow]:
    """
    Target CPA / ROAS **đang cấu hình** trên từng chiến dịch (không phải CPA thực tế từ metrics).
    Hỗ trợ scheme trên campaign và portfolio (bidding_strategy resource).
    """
    ga_service = client.get_service("GoogleAdsService")
    query = """
        SELECT
          customer.id,
          customer.descriptive_name,
          campaign.id,
          campaign.name,
          campaign.status,
          campaign.bidding_strategy_type,
          campaign.bidding_strategy,
          campaign.maximize_conversions.target_cpa_micros,
          campaign.target_cpa.target_cpa_micros,
          campaign.target_roas.target_roas,
          campaign.maximize_conversion_value.target_roas
        FROM campaign
        WHERE campaign.status != REMOVED
        ORDER BY campaign.name
    """.strip()

    rows: List[CampaignBiddingRow] = []
    for cid in customer_ids:
        cid = str(cid).strip().replace("-", "")
        if not cid:
            continue
        pending_portfolio: List[tuple[int, str]] = []
        try:
            stream = ga_service.search_stream(customer_id=cid, query=query)
            for batch in stream:
                for r in batch.results:
                    cap = r.campaign
                    st = cap.status.name if cap.status else ""
                    bst = cap.bidding_strategy_type.name if cap.bidding_strategy_type else ""
                    bs_res = str(cap.bidding_strategy or "")
                    tcpa = _target_cpa_from_campaign_proto(cap)
                    troas = _target_roas_from_campaign_proto(cap)
                    row = CampaignBiddingRow(
                        customer_id=str(r.customer.id),
                        customer_name=str(r.customer.descriptive_name or ""),
                        campaign_id=str(cap.id),
                        campaign_name=str(cap.name or ""),
                        status=st,
                        bidding_strategy_type=bst,
                        target_cpa=tcpa,
                        target_roas=troas,
                        bidding_strategy_resource=bs_res,
                    )
                    idx = len(rows)
                    rows.append(row)
                    if bs_res and (tcpa is None and troas is None):
                        pending_portfolio.append((idx, bs_res))
            if pending_portfolio:
                portfolio = _fetch_portfolio_bidding_targets(
                    ga_service,
                    cid,
                    [rn for _, rn in pending_portfolio],
                )
                for idx, rn in pending_portfolio:
                    ptcpa, ptroas = portfolio.get(rn, (None, None))
                    if ptcpa is None and ptroas is None:
                        continue
                    old = rows[idx]
                    rows[idx] = CampaignBiddingRow(
                        customer_id=old.customer_id,
                        customer_name=old.customer_name,
                        campaign_id=old.campaign_id,
                        campaign_name=old.campaign_name,
                        status=old.status,
                        bidding_strategy_type=old.bidding_strategy_type,
                        target_cpa=ptcpa if old.target_cpa is None else old.target_cpa,
                        target_roas=ptroas if old.target_roas is None else old.target_roas,
                        bidding_strategy_resource=old.bidding_strategy_resource,
                    )
        except GoogleAdsException as ex:
            raise GoogleAdsHelperError(
                f"Google Ads API error listing campaign bidding for customer {cid}:\n"
                f"{_format_googleads_exception(ex)}"
            ) from ex
        except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
            raise GoogleAdsHelperError(f"Transport error for customer {cid}: {ex}") from ex

    rows.sort(
        key=lambda x: (
            (x.customer_name or "").lower(),
            (x.campaign_name or "").lower(),
            x.campaign_id,
        )
    )
    return rows


def create_search_campaign(
    client: GoogleAdsClient,
    customer_id: str,
    *,
    campaign_name: str,
    daily_budget: float,
    final_url: str,
    headlines: Iterable[Any],
    descriptions: Iterable[Any],
    keywords: Iterable[Dict[str, str]],
    ad_group_name: Optional[str] = None,
    target_cpa: Optional[float] = None,
    default_cpc: Optional[float] = None,
    max_cpc_ceiling: Optional[float] = None,
    bidding_strategy: Optional[str] = None,
    geo_target_constant_ids: Optional[List[int]] = None,
    enable_campaign: bool = False,
    target_search_network: bool = False,
    target_content_network: bool = False,
    positive_geo_target_type: str = "PRESENCE",
    ad_schedules: Optional[Any] = None,
    pin_headline_count: int = 0,
    path1: Optional[str] = None,
    path2: Optional[str] = None,
) -> CreateCampaignResult:
    """
    Tạo Search campaign: budget + campaign (mặc định tắt Search Partners & chọn PRESENCE)
    + (tuỳ chọn) geo + ad schedule + ad group + keywords + RSA.
    Mặc định PAUSED để agent kiểm tra trước khi bật.
    """
    cid = normalize_google_ads_customer_id(customer_id)
    if not cid:
        raise GoogleAdsHelperError("Customer ID is required.")
    if daily_budget <= 0:
        raise GoogleAdsHelperError("daily_budget phải > 0.")

    name = (campaign_name or "").strip()
    if not name:
        raise GoogleAdsHelperError("campaign_name là bắt buộc.")

    url = (final_url or "").strip()
    if not url:
        raise GoogleAdsHelperError("final_url là bắt buộc cho Search campaign.")

    hlist = _normalize_rsa_items(headlines)
    dlist = _normalize_rsa_items(descriptions)
    if len(hlist) < 3:
        raise GoogleAdsHelperError("Cần ít nhất 3 headlines cho Responsive Search Ad.")
    if len(dlist) < 2:
        raise GoogleAdsHelperError("Cần ít nhất 2 descriptions cho Responsive Search Ad.")

    kw_specs: List[Dict[str, str]] = []
    for item in keywords:
        if not isinstance(item, dict):
            continue
        text = str(item.get("text", "") or "").strip()
        if not text:
            continue
        kw_specs.append({"text": text, "match_type": str(item.get("match_type", "PHRASE") or "PHRASE")})
    if not kw_specs:
        raise GoogleAdsHelperError("Cần ít nhất một keyword (mảng {text, match_type}).")

    geo_type_enum, canonical_geo_type = _parse_positive_geo_target_type(client, positive_geo_target_type)
    schedule_specs = parse_ad_schedule_specs(ad_schedules) if ad_schedules else []

    resolved_bidding = _resolve_search_bidding_strategy(
        bidding_strategy,
        target_cpa=target_cpa,
        default_cpc=default_cpc,
        max_cpc_ceiling=max_cpc_ceiling,
    )
    if resolved_bidding == "MANUAL_CPC" and (default_cpc is None or float(default_cpc) <= 0):
        raise GoogleAdsHelperError("MANUAL_CPC cần default_cpc > 0.")
    if resolved_bidding == "MAXIMIZE_CLICKS" and default_cpc and float(default_cpc) > 0:
        # Tránh nhầm trần CPC với bid thủ công.
        if max_cpc_ceiling is None or float(max_cpc_ceiling) <= 0:
            max_cpc_ceiling = float(default_cpc)
    use_manual_keyword_bids = resolved_bidding == "MANUAL_CPC"
    applied_ceiling: Optional[float] = None
    if resolved_bidding == "MAXIMIZE_CLICKS" and max_cpc_ceiling is not None and float(max_cpc_ceiling) > 0:
        applied_ceiling = float(max_cpc_ceiling)

    ag_name = (ad_group_name or f"{name} - Ad Group 1").strip()
    status_enum = client.enums.CampaignStatusEnum
    campaign_status = status_enum.ENABLED if enable_campaign else status_enum.PAUSED
    ad_group_status_enum = client.enums.AdGroupStatusEnum
    ad_group_ad_status_enum = client.enums.AdGroupAdStatusEnum
    ag_status = ad_group_status_enum.ENABLED if enable_campaign else ad_group_status_enum.PAUSED

    campaign_budget_service = client.get_service("CampaignBudgetService")
    campaign_service = client.get_service("CampaignService")
    campaign_criterion_service = client.get_service("CampaignCriterionService")
    ad_group_service = client.get_service("AdGroupService")
    ad_group_criterion_service = client.get_service("AdGroupCriterionService")
    ad_group_ad_service = client.get_service("AdGroupAdService")

    budget_op = client.get_type("CampaignBudgetOperation")
    budget_op.create.name = f"{name} Budget"
    budget_op.create.delivery_method = client.enums.BudgetDeliveryMethodEnum.STANDARD
    budget_op.create.amount_micros = _currency_to_micros(daily_budget)
    budget_op.create.explicitly_shared = False

    campaign_op = client.get_type("CampaignOperation")
    campaign = campaign_op.create
    campaign.name = name
    campaign.status = campaign_status
    campaign.advertising_channel_type = client.enums.AdvertisingChannelTypeEnum.SEARCH
    campaign.campaign_budget = ""
    campaign.network_settings.target_google_search = True
    campaign.network_settings.target_search_network = bool(target_search_network)
    campaign.network_settings.target_content_network = bool(target_content_network)
    campaign.network_settings.target_partner_search_network = False
    campaign.geo_target_type_setting.positive_geo_target_type = geo_type_enum

    eu_status = getattr(client.enums, "EuPoliticalAdvertisingStatusEnum", None)
    if eu_status is not None:
        does_not_contain = getattr(eu_status, "DOES_NOT_CONTAIN_EU_POLITICAL_ADVERTISING", None)
        if does_not_contain is not None:
            campaign.contains_eu_political_advertising = does_not_contain

    _apply_search_campaign_bidding(
        campaign,
        client,
        resolved_bidding,
        target_cpa=target_cpa,
        max_cpc_ceiling=applied_ceiling,
    )

    try:
        budget_response = campaign_budget_service.mutate_campaign_budgets(
            customer_id=cid,
            operations=[budget_op],
        )
        budget_resource_name = budget_response.results[0].resource_name
        campaign.campaign_budget = budget_resource_name
        campaign_response = campaign_service.mutate_campaigns(
            customer_id=cid,
            operations=[campaign_op],
        )
        campaign_resource_name = campaign_response.results[0].resource_name
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(
            f"Failed creating Search budget/campaign:\n{_format_googleads_exception(ex)}"
        ) from ex

    if geo_target_constant_ids:
        try:
            geo_service = client.get_service("GeoTargetConstantService")
            geo_ops = []
            for geo_id in geo_target_constant_ids:
                op = client.get_type("CampaignCriterionOperation")
                crit = op.create
                crit.campaign = campaign_resource_name
                crit.location.geo_target_constant = geo_service.geo_target_constant_path(int(geo_id))
                geo_ops.append(op)
            if geo_ops:
                campaign_criterion_service.mutate_campaign_criteria(customer_id=cid, operations=geo_ops)
        except GoogleAdsException as ex:
            raise GoogleAdsHelperError(
                f"Campaign created, but location targeting failed:\n{_format_googleads_exception(ex)}"
            ) from ex

    camp_tail_id = _resource_tail_id(campaign_resource_name)
    if schedule_specs:
        _apply_campaign_ad_schedules(
            client,
            cid,
            campaign_resource_name,
            camp_tail_id,
            schedule_specs,
            replace_existing=False,
        )

    try:
        ad_group_op = client.get_type("AdGroupOperation")
        ag = ad_group_op.create
        ag.name = ag_name
        ag.campaign = campaign_resource_name
        ag.status = ag_status
        ag.type_ = client.enums.AdGroupTypeEnum.SEARCH_STANDARD
        if use_manual_keyword_bids and default_cpc is not None and float(default_cpc) > 0:
            ag.cpc_bid_micros = _currency_to_micros(float(default_cpc))
        ag_response = ad_group_service.mutate_ad_groups(customer_id=cid, operations=[ad_group_op])
        ad_group_resource_name = ag_response.results[0].resource_name
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(
            f"Campaign created, but ad group failed:\n{_format_googleads_exception(ex)}"
        ) from ex

    try:
        kw_ops = []
        for spec in kw_specs:
            op = client.get_type("AdGroupCriterionOperation")
            crit = op.create
            crit.ad_group = ad_group_resource_name
            crit.status = client.enums.AdGroupCriterionStatusEnum.ENABLED
            crit.keyword.text = spec["text"]
            crit.keyword.match_type = _parse_keyword_match_type(client, spec["match_type"])
            if use_manual_keyword_bids and default_cpc is not None and float(default_cpc) > 0:
                crit.cpc_bid_micros = _currency_to_micros(float(default_cpc))
            kw_ops.append(op)
        ad_group_criterion_service.mutate_ad_group_criteria(customer_id=cid, operations=kw_ops)
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(
            f"Campaign/ad group created, but keywords failed:\n{_format_googleads_exception(ex)}"
        ) from ex

    ad_resource_name = ""
    try:
        ad_group_ad_op = client.get_type("AdGroupAdOperation")
        aga = ad_group_ad_op.create
        aga.ad_group = ad_group_resource_name
        aga.status = ag_status
        ad = aga.ad
        ad.final_urls.append(url)
        rsa = ad.responsive_search_ad
        pin_n = max(0, int(pin_headline_count or 0))
        rsa.headlines.extend(
            _build_rsa_text_assets(client, hlist[:15], max_len=30, is_headline=True, pin_first_n_to_pos1=pin_n)
        )
        rsa.descriptions.extend(
            _build_rsa_text_assets(client, dlist[:4], max_len=90, is_headline=False)
        )
        p1 = _sanitize_rsa_path(path1)
        p2 = _sanitize_rsa_path(path2)
        if p1:
            rsa.path1 = p1
        if p2:
            rsa.path2 = p2
        ad_response = ad_group_ad_service.mutate_ad_group_ads(customer_id=cid, operations=[ad_group_ad_op])
        ad_resource_name = ad_response.results[0].resource_name
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(
            f"Campaign/ad group/keywords created, but RSA failed:\n{_format_googleads_exception(ex)}"
        ) from ex

    return CreateCampaignResult(
        customer_id=cid,
        campaign_type="SEARCH",
        campaign_id=camp_tail_id,
        campaign_resource_name=campaign_resource_name,
        budget_resource_name=budget_resource_name,
        status="ENABLED" if enable_campaign else "PAUSED",
        ad_group_id=_resource_tail_id(ad_group_resource_name),
        ad_group_resource_name=ad_group_resource_name,
        ad_resource_name=ad_resource_name,
        keyword_count=len(kw_specs),
        bidding_strategy=resolved_bidding,
        max_cpc_ceiling=applied_ceiling,
        target_search_network=bool(target_search_network),
        positive_geo_target_type=canonical_geo_type,
        ad_schedule_count=len(schedule_specs),
    )


def get_yesterday_keyword_performance(
    client: GoogleAdsClient,
    customer_ids: Iterable[str],
) -> List[KeywordPerformanceRow]:
    """Chỉ số ngày hôm qua theo keyword (Search / mạng có keyword_view)."""
    period = get_keyword_metrics_for_date_range(client, customer_ids, "YESTERDAY")
    return [
        KeywordPerformanceRow(
            customer_id=p.customer_id,
            customer_name=p.customer_name,
            campaign_id=p.campaign_id,
            campaign_name=p.campaign_name,
            ad_group_id=p.ad_group_id,
            ad_group_name=p.ad_group_name,
            criterion_id=p.criterion_id,
            keyword_text=p.keyword_text,
            match_type=p.match_type,
            clicks=p.clicks,
            impressions=p.impressions,
            cost=p.cost,
            conversions=p.conversions,
        )
        for p in period
    ]


def create_performance_max_campaign_for_local_leads(
    client: GoogleAdsClient,
    customer_id: str,
    *,
    campaign_name: str,
    daily_budget: float,
    target_cpa: Optional[float] = None,
    geo_target_constant_ids: Optional[List[int]] = None,
    final_url: str = "https://example.com",
    business_name: str = "Local Service Business",
    headlines: Optional[Iterable[str]] = None,
    long_headlines: Optional[Iterable[str]] = None,
    descriptions: Optional[Iterable[str]] = None,
    positive_geo_target_type: str = "PRESENCE",
    ad_schedules: Optional[Any] = None,
) -> Dict[str, str]:
    """
    Creates a basic Performance Max campaign for local lead gen.

    Text assets: truyền headlines / long_headlines / descriptions để dùng copy thật.
    Nếu bỏ trống, fallback placeholder demo (tương thích web UI cũ).
    Ảnh/logo/video PMax vẫn cần bổ sung trên UI hoặc API riêng trước khi chạy.
    """
    customer_id = str(customer_id).strip().replace("-", "")
    if not customer_id:
        raise GoogleAdsHelperError("Customer ID is required.")
    if daily_budget <= 0:
        raise GoogleAdsHelperError("Daily budget must be > 0.")

    geo_type_enum, canonical_geo_type = _parse_positive_geo_target_type(client, positive_geo_target_type)
    schedule_specs = parse_ad_schedule_specs(ad_schedules) if ad_schedules else []

    campaign_budget_service = client.get_service("CampaignBudgetService")
    campaign_service = client.get_service("CampaignService")
    campaign_criterion_service = client.get_service("CampaignCriterionService")
    asset_group_service = client.get_service("AssetGroupService")
    asset_group_asset_service = client.get_service("AssetGroupAssetService")
    asset_service = client.get_service("AssetService")
    mutate_operation = client.get_type("MutateOperation")

    budget_amount_micros = int(round(daily_budget * 1_000_000))
    target_cpa_micros = None if target_cpa is None else int(round(target_cpa * 1_000_000))

    # 1) Create Campaign Budget
    budget_op = mutate_operation
    budget_op.campaign_budget_operation.create.name = f"{campaign_name} Budget"
    budget_op.campaign_budget_operation.create.delivery_method = client.enums.BudgetDeliveryMethodEnum.STANDARD
    budget_op.campaign_budget_operation.create.amount_micros = budget_amount_micros
    # PMax typically uses non-shared budgets per campaign.
    budget_op.campaign_budget_operation.create.explicitly_shared = False

    # 2) Create Campaign
    campaign_op = client.get_type("MutateOperation")
    campaign = campaign_op.campaign_operation.create
    campaign.name = campaign_name
    campaign.status = client.enums.CampaignStatusEnum.PAUSED
    campaign.advertising_channel_type = client.enums.AdvertisingChannelTypeEnum.PERFORMANCE_MAX
    campaign.campaign_budget = ""  # temp; set after budget created via resource name returned
    campaign.geo_target_type_setting.positive_geo_target_type = geo_type_enum

    eu_status = getattr(client.enums, "EuPoliticalAdvertisingStatusEnum", None)
    if eu_status is not None:
        does_not_contain = getattr(eu_status, "DOES_NOT_CONTAIN_EU_POLITICAL_ADVERTISING", None)
        if does_not_contain is not None:
            campaign.contains_eu_political_advertising = does_not_contain

    # Bidding: Maximize conversions (lead gen). Optionally set target CPA.
    if target_cpa_micros is not None:
        campaign.maximize_conversions.target_cpa_micros = target_cpa_micros
    else:
        campaign.maximize_conversions = client.get_type("MaximizeConversions")

    # API v23+ đã bỏ final_url_expansion_opt_out khỏi Campaign (giữ tương thích ngược nếu schema cũ có).
    if hasattr(campaign, "final_url_expansion_opt_out"):
        campaign.final_url_expansion_opt_out = False

    # 3) Execute budget + campaign
    try:
        budget_response = campaign_budget_service.mutate_campaign_budgets(
            customer_id=customer_id,
            operations=[budget_op.campaign_budget_operation],
        )
        budget_resource_name = budget_response.results[0].resource_name

        campaign.campaign_budget = budget_resource_name
        campaign_response = campaign_service.mutate_campaigns(
            customer_id=customer_id,
            operations=[campaign_op.campaign_operation],
        )
        campaign_resource_name = campaign_response.results[0].resource_name
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(f"Failed creating budget/campaign:\n{_format_googleads_exception(ex)}") from ex

    # 4) Optional location targeting via CampaignCriterion
    if geo_target_constant_ids:
        try:
            ops = []
            for geo_id in geo_target_constant_ids:
                op = client.get_type("CampaignCriterionOperation")
                crit = op.create
                crit.campaign = campaign_resource_name
                crit.location.geo_target_constant = client.get_service(
                    "GeoTargetConstantService"
                ).geo_target_constant_path(int(geo_id))
                ops.append(op)
            if ops:
                campaign_criterion_service.mutate_campaign_criteria(customer_id=customer_id, operations=ops)
        except GoogleAdsException as ex:
            raise GoogleAdsHelperError(
                f"Campaign created, but location targeting failed:\n{_format_googleads_exception(ex)}"
            ) from ex

    camp_tail_id = _resource_tail_id(campaign_resource_name)
    if schedule_specs:
        _apply_campaign_ad_schedules(
            client,
            customer_id,
            campaign_resource_name,
            camp_tail_id,
            schedule_specs,
            replace_existing=False,
        )

    # 5) Create minimal AssetGroup + text assets
    try:
        asset_group_op = client.get_type("AssetGroupOperation")
        ag = asset_group_op.create
        ag.name = f"{campaign_name} Asset Group"
        ag.campaign = campaign_resource_name
        ag.final_urls.append(final_url)
        ag.status = client.enums.AssetGroupStatusEnum.PAUSED

        ag_response = asset_group_service.mutate_asset_groups(customer_id=customer_id, operations=[asset_group_op])
        asset_group_resource_name = ag_response.results[0].resource_name

        hlist = [str(x).strip() for x in (headlines or []) if str(x).strip()]
        dlist = [str(x).strip() for x in (descriptions or []) if str(x).strip()]
        llist = [str(x).strip() for x in (long_headlines or []) if str(x).strip()]

        if hlist:
            if len(hlist) < 3:
                raise GoogleAdsHelperError("PMax cần ít nhất 3 headlines khi truyền headlines.")
            if len(dlist) < 2:
                raise GoogleAdsHelperError("PMax cần ít nhất 2 descriptions khi truyền headlines.")
        else:
            hlist = [
                f"{business_name} - Dịch vụ uy tín"[:30],
                f"{business_name}"[:30],
                "Liên hệ ngay hôm nay"[:30],
            ]
        if not dlist:
            dlist = [
                "Dịch vụ chuyên nghiệp, giá minh bạch. Liên hệ tư vấn miễn phí."[:90],
                "Đội ngũ kinh nghiệm, hỗ trợ nhanh chóng. Đặt lịch ngay."[:90],
            ]
        if not llist:
            seed = hlist[0] if hlist else business_name
            llist = [seed[:90]]
            if dlist:
                llist.append(dlist[0][:90])

        def _create_text_asset(asset_text: str) -> str:
            op = client.get_type("AssetOperation")
            asset = op.create
            asset.text_asset.text = asset_text
            resp = asset_service.mutate_assets(customer_id=customer_id, operations=[op])
            return resp.results[0].resource_name

        aga_ops = []
        field_enum = client.enums.AssetFieldTypeEnum
        for text in hlist[:15]:
            rn = _create_text_asset(text[:30])
            op = client.get_type("AssetGroupAssetOperation")
            aga = op.create
            aga.asset_group = asset_group_resource_name
            aga.asset = rn
            aga.field_type = field_enum.HEADLINE
            aga_ops.append(op)
        for text in llist[:5]:
            rn = _create_text_asset(text[:90])
            op = client.get_type("AssetGroupAssetOperation")
            aga = op.create
            aga.asset_group = asset_group_resource_name
            aga.asset = rn
            aga.field_type = field_enum.LONG_HEADLINE
            aga_ops.append(op)
        for text in dlist[:5]:
            rn = _create_text_asset(text[:90])
            op = client.get_type("AssetGroupAssetOperation")
            aga = op.create
            aga.asset_group = asset_group_resource_name
            aga.asset = rn
            aga.field_type = field_enum.DESCRIPTION
            aga_ops.append(op)

        asset_group_asset_service.mutate_asset_group_assets(customer_id=customer_id, operations=aga_ops)
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(
            "Campaign created, but AssetGroup/text assets failed. "
            "PMax vẫn cần ảnh/logo trước khi chạy đầy đủ.\n"
            f"{_format_googleads_exception(ex)}"
        ) from ex

    return {
        "budget_resource_name": budget_resource_name,
        "campaign_resource_name": campaign_resource_name,
        "asset_group_resource_name": asset_group_resource_name,
        "positive_geo_target_type": canonical_geo_type,
        "ad_schedule_count": str(len(schedule_specs)),
    }


def create_campaign_for_customer(
    client: GoogleAdsClient,
    customer_id: str,
    *,
    campaign_type: str,
    campaign_name: str,
    daily_budget: float,
    target_cpa: Optional[float] = None,
    geo_target_constant_ids: Optional[List[int]] = None,
    enable_campaign: bool = False,
    final_url: str = "",
    ad_group_name: Optional[str] = None,
    headlines: Optional[Iterable[str]] = None,
    long_headlines: Optional[Iterable[str]] = None,
    descriptions: Optional[Iterable[str]] = None,
    keywords: Optional[Iterable[Dict[str, str]]] = None,
    default_cpc: Optional[float] = None,
    max_cpc_ceiling: Optional[float] = None,
    bidding_strategy: Optional[str] = None,
    business_name: str = "Local Service Business",
    target_search_network: bool = False,
    target_content_network: bool = False,
    positive_geo_target_type: str = "PRESENCE",
    ad_schedules: Optional[Any] = None,
    pin_headline_count: int = 0,
    path1: Optional[str] = None,
    path2: Optional[str] = None,
) -> CreateCampaignResult:
    """Router tạo campaign theo loại: SEARCH hoặc PERFORMANCE_MAX."""
    ctype = (campaign_type or "").strip().upper().replace("-", "_")
    if ctype in ("SEARCH", "SEARCH_NETWORK"):
        return create_search_campaign(
            client,
            customer_id,
            campaign_name=campaign_name,
            daily_budget=daily_budget,
            final_url=final_url,
            headlines=headlines or [],
            descriptions=descriptions or [],
            keywords=keywords or [],
            ad_group_name=ad_group_name,
            target_cpa=target_cpa,
            default_cpc=default_cpc,
            max_cpc_ceiling=max_cpc_ceiling,
            bidding_strategy=bidding_strategy,
            geo_target_constant_ids=geo_target_constant_ids,
            enable_campaign=enable_campaign,
            target_search_network=target_search_network,
            target_content_network=target_content_network,
            positive_geo_target_type=positive_geo_target_type,
            ad_schedules=ad_schedules,
            pin_headline_count=pin_headline_count,
            path1=path1,
            path2=path2,
        )
    if ctype in ("PERFORMANCE_MAX", "PMAX", "PERFORMANCEMAX"):
        raw = create_performance_max_campaign_for_local_leads(
            client,
            customer_id,
            campaign_name=campaign_name,
            daily_budget=daily_budget,
            target_cpa=target_cpa,
            geo_target_constant_ids=geo_target_constant_ids,
            final_url=final_url or "https://example.com",
            business_name=business_name,
            headlines=headlines,
            long_headlines=long_headlines,
            descriptions=descriptions,
            positive_geo_target_type=positive_geo_target_type,
            ad_schedules=ad_schedules,
        )
        cid = normalize_google_ads_customer_id(customer_id)
        return CreateCampaignResult(
            customer_id=cid,
            campaign_type="PERFORMANCE_MAX",
            campaign_id=_resource_tail_id(raw["campaign_resource_name"]),
            campaign_resource_name=raw["campaign_resource_name"],
            budget_resource_name=raw["budget_resource_name"],
            status="PAUSED",
            asset_group_resource_name=raw.get("asset_group_resource_name", ""),
            positive_geo_target_type=raw.get("positive_geo_target_type", ""),
            ad_schedule_count=int(raw.get("ad_schedule_count", 0) or 0),
        )
    raise GoogleAdsHelperError(
        f"campaign_type không hỗ trợ: {campaign_type!r}. Dùng SEARCH hoặc PERFORMANCE_MAX."
    )


def optimize_budgets_by_cpa(
    client: GoogleAdsClient,
    customer_id: str,
    *,
    target_cpa: float,
    date_range: str = "LAST_30_DAYS",
    increase_pct: float = 0.10,
) -> Dict[str, Any]:
    """
    Loops through enabled campaigns and increases daily budget when CPA < target.

    GAQL notes:
    - We query `campaign.campaign_budget` to know which budget resource to update.
    - We query `metrics.cost_micros` and `metrics.conversions` to compute CPA:
        CPA = (cost_micros/1e6) / conversions
    - We filter to ENABLED campaigns (active). Change if you want PAUSED included.
    """
    if target_cpa <= 0:
        raise GoogleAdsHelperError("target_cpa must be > 0")
    if increase_pct <= 0:
        raise GoogleAdsHelperError("increase_pct must be > 0")

    customer_id = str(customer_id).strip().replace("-", "")

    ga_service = client.get_service("GoogleAdsService")
    budget_service = client.get_service("CampaignBudgetService")

    query = f"""
        SELECT
          campaign.id,
          campaign.name,
          campaign.status,
          campaign.campaign_budget,
          campaign_budget.amount_micros,
          metrics.cost_micros,
          metrics.conversions
        FROM campaign
        WHERE campaign.status = ENABLED
          AND segments.date DURING {date_range}
    """.strip()

    updated: List[Dict[str, Any]] = []
    skipped: List[Dict[str, Any]] = []

    try:
        stream = ga_service.search_stream(customer_id=customer_id, query=query)
        for batch in stream:
            for r in batch.results:
                conversions = float(r.metrics.conversions or 0.0)
                cost = float((r.metrics.cost_micros or 0) / 1_000_000.0)
                if conversions <= 0:
                    skipped.append(
                        {
                            "campaign_id": str(r.campaign.id),
                            "campaign_name": str(r.campaign.name),
                            "reason": "No conversions in date range",
                        }
                    )
                    continue

                cpa = cost / conversions
                current_budget_micros = int(r.campaign_budget.amount_micros or 0)
                if current_budget_micros <= 0:
                    skipped.append(
                        {
                            "campaign_id": str(r.campaign.id),
                            "campaign_name": str(r.campaign.name),
                            "reason": "Budget amount missing/zero",
                        }
                    )
                    continue

                if cpa >= target_cpa:
                    skipped.append(
                        {
                            "campaign_id": str(r.campaign.id),
                            "campaign_name": str(r.campaign.name),
                            "reason": f"CPA {cpa:.2f} >= target {target_cpa:.2f}",
                        }
                    )
                    continue

                new_budget_micros = int(math.floor(current_budget_micros * (1.0 + increase_pct)))
                op = client.get_type("CampaignBudgetOperation")
                op.update.resource_name = str(r.campaign.campaign_budget)
                op.update.amount_micros = new_budget_micros
                op.update_mask.CopyFrom(FieldMask(paths=["amount_micros"]))

                budget_service.mutate_campaign_budgets(customer_id=customer_id, operations=[op])

                updated.append(
                    {
                        "campaign_id": str(r.campaign.id),
                        "campaign_name": str(r.campaign.name),
                        "old_daily_budget": current_budget_micros / 1_000_000.0,
                        "new_daily_budget": new_budget_micros / 1_000_000.0,
                        "cpa": cpa,
                    }
                )
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(f"Budget optimization failed:\n{_format_googleads_exception(ex)}") from ex
    except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
        raise GoogleAdsHelperError(f"Transport error during optimization: {ex}") from ex

    return {"updated": updated, "skipped": skipped}


@dataclass(frozen=True)
class AccountBudgetSnapshot:
    """Ngân sách cấp tài khoản (account budget) — không phải campaign budget."""

    customer_id: str
    customer_name: str
    currency_code: str
    account_budget_id: str
    limit_micros: Optional[int]
    served_micros: int
    remaining_micros: Optional[int]
    is_unlimited: bool


@dataclass(frozen=True)
class BudgetRunwayEvaluation:
    customer_id: str
    customer_name: str
    currency_code: str
    total_daily_micros: int
    enabled_campaign_count: int
    remaining_micros: Optional[int]
    limit_micros: Optional[int]
    days_remaining: Optional[float]
    should_alert: bool
    status: str  # ok | alert | no_account_budget | no_daily_budget | error
    message: str


def get_enabled_campaigns_daily_budget_total(
    client: GoogleAdsClient,
    customer_id: str,
) -> Tuple[int, int, str]:
    """
    Tổng ngân sách ngày của chiến dịch ENABLED, khử trùng theo campaign_budget resource.
    Returns (total_micros, campaign_count, customer_name).
    """
    customer_id = str(customer_id).strip().replace("-", "")
    ga_service = client.get_service("GoogleAdsService")
    query = """
        SELECT
          customer.id,
          customer.descriptive_name,
          campaign.id,
          campaign.campaign_budget,
          campaign_budget.amount_micros
        FROM campaign
        WHERE campaign.status = ENABLED
    """.strip()

    budget_micros_by_resource: Dict[str, int] = {}
    customer_name = ""
    try:
        stream = ga_service.search_stream(customer_id=customer_id, query=query)
        for batch in stream:
            for r in batch.results:
                customer_name = str(r.customer.descriptive_name or customer_name)
                budget_rn = str(r.campaign.campaign_budget or "")
                if not budget_rn:
                    continue
                amount = int(r.campaign_budget.amount_micros or 0)
                if amount <= 0:
                    continue
                prev = budget_micros_by_resource.get(budget_rn, 0)
                if amount > prev:
                    budget_micros_by_resource[budget_rn] = amount
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(
            f"Failed to fetch enabled campaign budgets for {customer_id}:\n"
            f"{_format_googleads_exception(ex)}"
        ) from ex
    except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
        raise GoogleAdsHelperError(f"Transport error for customer {customer_id}: {ex}") from ex

    total = sum(budget_micros_by_resource.values())
    return total, len(budget_micros_by_resource), customer_name


def get_account_budget_remaining(
    client: GoogleAdsClient,
    customer_id: str,
) -> AccountBudgetSnapshot:
    """
    Lấy ngân sách tài khoản còn lại từ account_budget (adjusted limit - amount served).
    """
    customer_id = str(customer_id).strip().replace("-", "")
    ga_service = client.get_service("GoogleAdsService")
    query = """
        SELECT
          customer.id,
          customer.descriptive_name,
          customer.currency_code,
          account_budget.id,
          account_budget.status,
          account_budget.adjusted_spending_limit_micros,
          account_budget.adjusted_spending_limit_type,
          account_budget.amount_served_micros
        FROM account_budget
        WHERE account_budget.status = APPROVED
        ORDER BY account_budget.id DESC
        LIMIT 1
    """.strip()

    try:
        resp = ga_service.search(customer_id=customer_id, query=query)
        for r in resp:
            name = str(r.customer.descriptive_name or "")
            currency = str(r.customer.currency_code or "USD")
            ab = r.account_budget
            limit_type = ""
            if ab.adjusted_spending_limit_type:
                limit_type = str(ab.adjusted_spending_limit_type.name or "").upper()
            limit_micros: Optional[int] = None
            if ab.adjusted_spending_limit_micros is not None:
                try:
                    limit_micros = int(ab.adjusted_spending_limit_micros)
                except (TypeError, ValueError):
                    limit_micros = None
            served = int(ab.amount_served_micros or 0)
            is_unlimited = limit_type in ("INFINITE", "UNLIMITED") or (
                limit_micros is None or limit_micros <= 0
            )
            remaining: Optional[int] = None
            if not is_unlimited and limit_micros is not None and limit_micros > 0:
                remaining = max(0, limit_micros - served)
            return AccountBudgetSnapshot(
                customer_id=customer_id,
                customer_name=name,
                currency_code=currency,
                account_budget_id=str(ab.id or ""),
                limit_micros=limit_micros if not is_unlimited else None,
                served_micros=served,
                remaining_micros=remaining,
                is_unlimited=is_unlimited,
            )
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(
            f"Failed to fetch account budget for {customer_id}:\n{_format_googleads_exception(ex)}"
        ) from ex
    except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
        raise GoogleAdsHelperError(f"Transport error for customer {customer_id}: {ex}") from ex

    return AccountBudgetSnapshot(
        customer_id=customer_id,
        customer_name="",
        currency_code="USD",
        account_budget_id="",
        limit_micros=None,
        served_micros=0,
        remaining_micros=None,
        is_unlimited=True,
    )


def evaluate_budget_runway(
    client: GoogleAdsClient,
    customer_id: str,
    *,
    runway_days_threshold: float = 4.0,
) -> BudgetRunwayEvaluation:
    """
    So sánh tổng ngân sách ngày (ENABLED) với ngân sách tài khoản còn lại.
    should_alert khi total_daily * runway_days_threshold > remaining.
    """
    customer_id = str(customer_id).strip().replace("-", "")
    total_daily, _budget_count, name_from_campaigns = get_enabled_campaigns_daily_budget_total(
        client, customer_id
    )
    account = get_account_budget_remaining(client, customer_id)
    customer_name = account.customer_name or name_from_campaigns
    currency = account.currency_code or "USD"

    if account.is_unlimited or account.remaining_micros is None:
        return BudgetRunwayEvaluation(
            customer_id=customer_id,
            customer_name=customer_name,
            currency_code=currency,
            total_daily_micros=total_daily,
            enabled_campaign_count=_budget_count,
            remaining_micros=None,
            limit_micros=account.limit_micros,
            days_remaining=None,
            should_alert=False,
            status="no_account_budget",
            message="Tài khoản không có account budget giới hạn (prepay/unlimited).",
        )

    if total_daily <= 0:
        return BudgetRunwayEvaluation(
            customer_id=customer_id,
            customer_name=customer_name,
            currency_code=currency,
            total_daily_micros=0,
            enabled_campaign_count=_budget_count,
            remaining_micros=account.remaining_micros,
            limit_micros=account.limit_micros,
            days_remaining=None,
            should_alert=False,
            status="no_daily_budget",
            message="Không có chiến dịch ENABLED với ngân sách ngày > 0.",
        )

    remaining = account.remaining_micros
    days_remaining = remaining / float(total_daily) if remaining is not None else None
    threshold_micros = int(total_daily * runway_days_threshold)
    should_alert = remaining is not None and threshold_micros > remaining

    if should_alert:
        msg = (
            f"Ngân sách còn ~{days_remaining:.1f} ngày "
            f"(tổng NS ngày × {runway_days_threshold:g} > NS còn lại)."
        )
        status = "alert"
    else:
        msg = f"Ổn định (~{days_remaining:.1f} ngày còn lại theo NS ngày hiện tại)."
        status = "ok"

    return BudgetRunwayEvaluation(
        customer_id=customer_id,
        customer_name=customer_name,
        currency_code=currency,
        total_daily_micros=total_daily,
        enabled_campaign_count=_budget_count,
        remaining_micros=remaining,
        limit_micros=account.limit_micros,
        days_remaining=days_remaining,
        should_alert=should_alert,
        status=status,
        message=msg,
    )


# Language / geo criterion IDs phổ biến (Keyword Planner).
# https://developers.google.com/google-ads/api/data/codes-formats#languages
# https://developers.google.com/google-ads/api/data/geotargets
DEFAULT_KEYWORD_PLAN_LANGUAGE_ID = "1040"  # Vietnamese
DEFAULT_KEYWORD_PLAN_LOCATION_IDS: Tuple[str, ...] = ("2704",)  # Vietnam


def generate_keyword_ideas(
    client: GoogleAdsClient,
    customer_id: str,
    *,
    keywords: Optional[Iterable[str]] = None,
    page_url: str = "",
    language_id: str = DEFAULT_KEYWORD_PLAN_LANGUAGE_ID,
    location_ids: Optional[Iterable[str]] = None,
    keyword_plan_network: str = "GOOGLE_SEARCH_AND_PARTNERS",
    include_adult_keywords: bool = False,
    page_size: int = 0,
) -> List[KeywordIdeaRow]:
    """
    Mở rộng từ khóa mới từ seed (giống UI «Khám phá các từ khóa mới»).

    Cần ít nhất một trong: keywords (danh sách seed) hoặc page_url.
    location_ids: criterion ID geo (mặc định Việt Nam 2704).
    language_id: criterion ID ngôn ngữ (mặc định tiếng Việt 1040).
    page_size: giới hạn số ý tưởng trả về (0 = lấy hết trang API trả về).
    """
    cid = normalize_google_ads_customer_id(customer_id)
    if not cid:
        raise GoogleAdsHelperError("Thiếu customer_id hợp lệ để GenerateKeywordIdeas.")

    seed_keywords = [str(k).strip() for k in (keywords or []) if str(k).strip()]
    url = (page_url or "").strip()
    if not seed_keywords and not url:
        raise GoogleAdsHelperError(
            "Cần ít nhất một từ khóa seed (keywords) hoặc page_url để GenerateKeywordIdeas."
        )

    lang = str(language_id or DEFAULT_KEYWORD_PLAN_LANGUAGE_ID).strip()
    if not lang.isdigit():
        raise GoogleAdsHelperError(f"language_id không hợp lệ: {language_id!r}")

    locs_raw = list(location_ids) if location_ids is not None else list(DEFAULT_KEYWORD_PLAN_LOCATION_IDS)
    locs: List[str] = []
    for loc in locs_raw:
        s = str(loc).strip()
        if not s:
            continue
        if not s.isdigit():
            raise GoogleAdsHelperError(f"location_id không hợp lệ: {loc!r}")
        locs.append(s)
    if not locs:
        raise GoogleAdsHelperError("Cần ít nhất một location_id (geo target).")

    network_name = (keyword_plan_network or "GOOGLE_SEARCH_AND_PARTNERS").strip().upper()
    network_enum = client.enums.KeywordPlanNetworkEnum
    network_value = getattr(network_enum, network_name, None)
    if network_value is None:
        raise GoogleAdsHelperError(
            f"keyword_plan_network không hợp lệ: {keyword_plan_network!r}. "
            "Dùng GOOGLE_SEARCH hoặc GOOGLE_SEARCH_AND_PARTNERS."
        )

    idea_service = client.get_service("KeywordPlanIdeaService")
    ga_service = client.get_service("GoogleAdsService")

    request = client.get_type("GenerateKeywordIdeasRequest")
    request.customer_id = cid
    request.language = ga_service.language_constant_path(lang)
    request.geo_target_constants.extend(
        [ga_service.geo_target_constant_path(loc) for loc in locs]
    )
    request.include_adult_keywords = bool(include_adult_keywords)
    request.keyword_plan_network = network_value

    if seed_keywords and not url:
        request.keyword_seed.keywords.extend(seed_keywords)
    elif url and not seed_keywords:
        request.url_seed.url = url
    else:
        request.keyword_and_url_seed.url = url
        request.keyword_and_url_seed.keywords.extend(seed_keywords)

    try:
        response = idea_service.generate_keyword_ideas(request=request)
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(
            f"Google Ads API error GenerateKeywordIdeas for {cid}:\n{_format_googleads_exception(ex)}"
        ) from ex
    except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
        raise GoogleAdsHelperError(f"Transport error GenerateKeywordIdeas for {cid}: {ex}") from ex

    limit = int(page_size) if page_size and int(page_size) > 0 else 0
    out: List[KeywordIdeaRow] = []
    for idea in response:
        metrics = getattr(idea, "keyword_idea_metrics", None)
        avg = int(getattr(metrics, "avg_monthly_searches", 0) or 0) if metrics else 0
        competition = _proto_enum_name(getattr(metrics, "competition", None)) if metrics else ""
        comp_idx_raw = getattr(metrics, "competition_index", None) if metrics else None
        try:
            competition_index = int(comp_idx_raw) if comp_idx_raw is not None else None
        except (TypeError, ValueError):
            competition_index = None

        low_bid = _micros_to_currency(getattr(metrics, "low_top_of_page_bid_micros", None)) if metrics else None
        high_bid = _micros_to_currency(getattr(metrics, "high_top_of_page_bid_micros", None)) if metrics else None

        volumes: List[Dict[str, Any]] = []
        if metrics is not None:
            for mv in getattr(metrics, "monthly_search_volumes", []) or []:
                try:
                    month_raw = getattr(mv, "month", None)
                    # MonthOfYear enum: JANUARY=2 … DECEMBER=13 → calendar 1–12
                    month_num: Optional[int] = None
                    try:
                        enum_int = int(month_raw) if month_raw is not None else 0
                        if 2 <= enum_int <= 13:
                            month_num = enum_int - 1
                    except (TypeError, ValueError):
                        month_num = None
                    volumes.append(
                        {
                            "year": int(getattr(mv, "year", 0) or 0),
                            "month": month_num,
                            "month_name": _proto_enum_name(month_raw),
                            "monthly_searches": int(getattr(mv, "monthly_searches", 0) or 0),
                        }
                    )
                except (TypeError, ValueError):
                    continue

        out.append(
            KeywordIdeaRow(
                keyword_text=str(getattr(idea, "text", "") or ""),
                avg_monthly_searches=avg,
                competition=competition,
                competition_index=competition_index,
                low_top_of_page_bid=low_bid,
                high_top_of_page_bid=high_bid,
                monthly_search_volumes=tuple(volumes),
            )
        )
        if limit and len(out) >= limit:
            break

    out.sort(
        key=lambda x: (
            -x.avg_monthly_searches,
            (x.keyword_text or "").lower(),
        )
    )
    return out


def _extract_policy_summary(ps: Any) -> Dict[str, Any]:
    """Trích xuất policy_summary (approval_status, review_status, policy_topic_entries + evidences)."""
    if ps is None:
        return {"approval_status": "", "review_status": "", "policy_topic_entries": []}
    approval_status = _proto_enum_name(getattr(ps, "approval_status", None))
    review_status = _proto_enum_name(getattr(ps, "review_status", None))
    topics: List[Dict[str, Any]] = []
    for entry in getattr(ps, "policy_topic_entries", []) or []:
        evidences: List[Dict[str, Any]] = []
        for ev in getattr(entry, "evidences", []) or []:
            ev_obj: Dict[str, Any] = {}
            tl = getattr(ev, "text_list", None)
            if tl and getattr(tl, "texts", None):
                texts = [str(t) for t in tl.texts if str(t).strip()]
                if texts:
                    ev_obj["texts"] = texts
            dtl = getattr(ev, "destination_text_list", None)
            if dtl and getattr(dtl, "destination_texts", None):
                dtexts = [str(t) for t in dtl.destination_texts if str(t).strip()]
                if dtexts:
                    ev_obj["destination_texts"] = dtexts
            wl = getattr(ev, "website_list", None)
            if wl and getattr(wl, "websites", None):
                sites = [str(s) for s in wl.websites if str(s).strip()]
                if sites:
                    ev_obj["websites"] = sites
            lc = getattr(ev, "language_code", None)
            if lc and str(lc).strip():
                ev_obj["language_code"] = str(lc).strip()
            dm = getattr(ev, "destination_mismatch", None)
            if dm and getattr(dm, "url_types", None):
                ev_obj["destination_mismatch"] = [_proto_enum_name(u) for u in dm.url_types]
            dnw = getattr(ev, "destination_not_working", None)
            if dnw and getattr(dnw, "expanded_url", None):
                ev_obj["destination_not_working"] = str(dnw.expanded_url)
            if ev_obj:
                evidences.append(ev_obj)
        topic_name = str(getattr(entry, "topic", "") or "")
        topic_type = _proto_enum_name(getattr(entry, "type_", None))
        if topic_name or topic_type or evidences:
            topics.append(
                {
                    "topic": topic_name,
                    "type": topic_type,
                    "evidences": evidences,
                }
            )
    return {
        "approval_status": approval_status,
        "review_status": review_status,
        "policy_topic_entries": topics,
    }


def _is_policy_flagged(policy_summary: Dict[str, Any], primary_status: str = "") -> bool:
    approval = str(policy_summary.get("approval_status") or "").upper()
    if approval and approval not in ("APPROVED", "UNSPECIFIED", "UNKNOWN"):
        return True
    if policy_summary.get("policy_topic_entries"):
        return True
    ps = str(primary_status or "").upper()
    if ps in ("NOT_ELIGIBLE", "LIMITED", "PENDING"):
        return True
    return False


def get_pmax_asset_groups_for_customer(
    client: GoogleAdsClient,
    customer_id: str,
    *,
    campaign_id: Optional[str] = None,
    asset_group_id: Optional[str] = None,
    include_campaign_assets: bool = True,
) -> Dict[str, Any]:
    """
    Đọc chi tiết Asset Group PMax (final_urls, path1/path2, ad_strength,
    asset_automation_settings, toàn bộ text/image/video assets + policy_summary,
    Search Themes / Audience signals và Campaign Assets).
    """
    cid = normalize_google_ads_customer_id(customer_id)
    if not cid:
        raise GoogleAdsHelperError("customer_id hợp lệ là bắt buộc.")

    cap_id = str(campaign_id or "").strip().replace("-", "")
    ag_id = str(asset_group_id or "").strip().replace("-", "")
    if cap_id and not cap_id.isdigit():
        raise GoogleAdsHelperError("campaign_id không hợp lệ.")
    if ag_id and not ag_id.isdigit():
        raise GoogleAdsHelperError("asset_group_id không hợp lệ.")

    where_parts: List[str] = []
    if cap_id:
        where_parts.append(f"AND campaign.id = {cap_id}")
    if ag_id:
        where_parts.append(f"AND asset_group.id = {ag_id}")
    where_extra = "\n          ".join(where_parts)

    ga_service = client.get_service("GoogleAdsService")

    q_ag = f"""
        SELECT
          campaign.id,
          campaign.name,
          campaign.status,
          campaign.advertising_channel_type,
          campaign.asset_automation_settings,
          campaign.brand_guidelines_enabled,
          asset_group.id,
          asset_group.resource_name,
          asset_group.name,
          asset_group.status,
          asset_group.primary_status,
          asset_group.primary_status_reasons,
          asset_group.final_urls,
          asset_group.path1,
          asset_group.path2,
          asset_group.ad_strength
        FROM asset_group
        WHERE asset_group.status != REMOVED
          {where_extra}
        ORDER BY campaign.id, asset_group.id
    """.strip()

    ag_map: Dict[str, Dict[str, Any]] = {}
    campaign_ids_seen: List[str] = []
    try:
        for batch in ga_service.search_stream(customer_id=cid, query=q_ag):
            for r in batch.results:
                ag = r.asset_group
                camp = r.campaign
                this_ag_id = str(ag.id)
                this_cap_id = str(camp.id)
                if this_cap_id not in campaign_ids_seen:
                    campaign_ids_seen.append(this_cap_id)
                auto_settings = [
                    {
                        "type": _proto_enum_name(getattr(s, "asset_automation_type", None)),
                        "status": _proto_enum_name(getattr(s, "asset_automation_status", None)),
                    }
                    for s in (getattr(camp, "asset_automation_settings", None) or [])
                ]
                ag_map[this_ag_id] = {
                    "campaign_id": this_cap_id,
                    "campaign_name": str(camp.name or ""),
                    "campaign_status": _proto_enum_name(getattr(camp, "status", None)),
                    "advertising_channel_type": _proto_enum_name(getattr(camp, "advertising_channel_type", None)),
                    "brand_guidelines_enabled": bool(getattr(camp, "brand_guidelines_enabled", False)),
                    "asset_automation_settings": auto_settings,
                    "asset_group_id": this_ag_id,
                    "resource_name": str(ag.resource_name or ""),
                    "name": str(ag.name or ""),
                    "status": _proto_enum_name(getattr(ag, "status", None)),
                    "primary_status": _proto_enum_name(getattr(ag, "primary_status", None)),
                    "primary_status_reasons": [
                        _proto_enum_name(x) for x in (getattr(ag, "primary_status_reasons", None) or [])
                    ],
                    "final_urls": [str(u) for u in (getattr(ag, "final_urls", None) or []) if str(u).strip()],
                    "path1": str(getattr(ag, "path1", "") or ""),
                    "path2": str(getattr(ag, "path2", "") or ""),
                    "ad_strength": _proto_enum_name(getattr(ag, "ad_strength", None)),
                    "assets": [],
                    "search_themes": [],
                    "audiences": [],
                }
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(
            f"Google Ads API error (asset_group) for customer {cid}:\n{_format_googleads_exception(ex)}"
        ) from ex
    except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
        raise GoogleAdsHelperError(f"Transport error (asset_group) for customer {cid}: {ex}") from ex

    policy_issues: List[Dict[str, Any]] = []
    for ag_obj in ag_map.values():
        if str(ag_obj["primary_status"]).upper() in ("NOT_ELIGIBLE", "LIMITED", "PENDING"):
            policy_issues.append(
                {
                    "scope": "ASSET_GROUP",
                    "campaign_id": ag_obj["campaign_id"],
                    "asset_group_id": ag_obj["asset_group_id"],
                    "name": ag_obj["name"],
                    "primary_status": ag_obj["primary_status"],
                    "primary_status_reasons": ag_obj["primary_status_reasons"],
                }
            )

    if ag_map:
        q_aga = f"""
            SELECT
              campaign.id,
              asset_group.id,
              asset_group_asset.resource_name,
              asset_group_asset.field_type,
              asset_group_asset.status,
              asset_group_asset.primary_status,
              asset_group_asset.primary_status_reasons,
              asset_group_asset.policy_summary.approval_status,
              asset_group_asset.policy_summary.review_status,
              asset_group_asset.policy_summary.policy_topic_entries,
              asset_group_asset.source,
              asset.id,
              asset.name,
              asset.type,
              asset.source,
              asset.text_asset.text,
              asset.image_asset.full_size.url,
              asset.youtube_video_asset.youtube_video_id,
              asset.call_to_action_asset.call_to_action,
              asset.policy_summary.approval_status,
              asset.policy_summary.policy_topic_entries
            FROM asset_group_asset
            WHERE asset_group_asset.status != REMOVED
              {where_extra}
        """.strip()
        try:
            for batch in ga_service.search_stream(customer_id=cid, query=q_aga):
                for r in batch.results:
                    this_ag_id = str(r.asset_group.id)
                    if this_ag_id not in ag_map:
                        continue
                    aga = r.asset_group_asset
                    a = r.asset
                    aga_ps = _extract_policy_summary(getattr(aga, "policy_summary", None))
                    a_ps = _extract_policy_summary(getattr(a, "policy_summary", None))
                    primary_status = _proto_enum_name(getattr(aga, "primary_status", None))
                    primary_reasons = [
                        _proto_enum_name(x) for x in (getattr(aga, "primary_status_reasons", None) or [])
                    ]
                    item = {
                        "resource_name": str(aga.resource_name or ""),
                        "asset_id": str(a.id),
                        "asset_name": str(a.name or ""),
                        "asset_type": _proto_enum_name(getattr(a, "type_", None)),
                        "field_type": _proto_enum_name(getattr(aga, "field_type", None)),
                        "status": _proto_enum_name(getattr(aga, "status", None)),
                        "source": _proto_enum_name(getattr(aga, "source", None)),
                        "primary_status": primary_status,
                        "primary_status_reasons": primary_reasons,
                        "text": str(getattr(getattr(a, "text_asset", None), "text", "") or ""),
                        "image_url": str(
                            getattr(getattr(getattr(a, "image_asset", None), "full_size", None), "url", "") or ""
                        ),
                        "youtube_video_id": str(
                            getattr(getattr(a, "youtube_video_asset", None), "youtube_video_id", "") or ""
                        ),
                        "call_to_action": _proto_enum_name(
                            getattr(getattr(a, "call_to_action_asset", None), "call_to_action", None)
                        ),
                        "policy_summary": aga_ps,
                        "asset_policy_summary": a_ps,
                    }
                    ag_map[this_ag_id]["assets"].append(item)
                    if _is_policy_flagged(aga_ps, primary_status) or _is_policy_flagged(a_ps):
                        policy_issues.append(
                            {
                                "scope": "ASSET_GROUP_ASSET",
                                "campaign_id": str(r.campaign.id),
                                "asset_group_id": this_ag_id,
                                "field_type": item["field_type"],
                                "asset_id": item["asset_id"],
                                "resource_name": item["resource_name"],
                                "text": item["text"],
                                "image_url": item["image_url"],
                                "youtube_video_id": item["youtube_video_id"],
                                "primary_status": primary_status,
                                "primary_status_reasons": primary_reasons,
                                "policy_summary": aga_ps,
                                "asset_policy_summary": a_ps,
                            }
                        )
        except GoogleAdsException as ex:
            raise GoogleAdsHelperError(
                f"Google Ads API error (asset_group_asset) for customer {cid}:\n{_format_googleads_exception(ex)}"
            ) from ex
        except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
            raise GoogleAdsHelperError(f"Transport error (asset_group_asset) for customer {cid}: {ex}") from ex

        sig_where = " AND ".join(
            p.replace("AND ", "", 1) for p in where_parts
        )
        sig_where_clause = f"WHERE {sig_where}" if sig_where else ""
        q_sig = f"""
            SELECT
              campaign.id,
              asset_group.id,
              asset_group_signal.resource_name,
              asset_group_signal.approval_status,
              asset_group_signal.disapproval_reasons,
              asset_group_signal.search_theme.text,
              asset_group_signal.audience.audience
            FROM asset_group_signal
            {sig_where_clause}
        """.strip()
        try:
            for batch in ga_service.search_stream(customer_id=cid, query=q_sig):
                for r in batch.results:
                    this_ag_id = str(r.asset_group.id)
                    if this_ag_id not in ag_map:
                        continue
                    sig = r.asset_group_signal
                    approval = _proto_enum_name(getattr(sig, "approval_status", None))
                    reasons = [str(x) for x in (getattr(sig, "disapproval_reasons", None) or []) if str(x).strip()]
                    st_text = str(getattr(getattr(sig, "search_theme", None), "text", "") or "").strip()
                    aud_rn = str(getattr(getattr(sig, "audience", None), "audience", "") or "").strip()
                    sig_obj = {
                        "resource_name": str(sig.resource_name or ""),
                        "approval_status": approval,
                        "disapproval_reasons": reasons,
                    }
                    if st_text:
                        sig_obj["text"] = st_text
                        ag_map[this_ag_id]["search_themes"].append(sig_obj)
                    elif aud_rn:
                        sig_obj["audience"] = aud_rn
                        ag_map[this_ag_id]["audiences"].append(sig_obj)
                    if (approval and approval not in ("APPROVED", "UNSPECIFIED", "UNKNOWN")) or reasons:
                        policy_issues.append(
                            {
                                "scope": "ASSET_GROUP_SIGNAL",
                                "campaign_id": str(r.campaign.id),
                                "asset_group_id": this_ag_id,
                                "resource_name": sig_obj["resource_name"],
                                "text": st_text or aud_rn,
                                "approval_status": approval,
                                "disapproval_reasons": reasons,
                            }
                        )
        except GoogleAdsException as ex:
            raise GoogleAdsHelperError(
                f"Google Ads API error (asset_group_signal) for customer {cid}:\n{_format_googleads_exception(ex)}"
            ) from ex
        except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
            raise GoogleAdsHelperError(f"Transport error (asset_group_signal) for customer {cid}: {ex}") from ex

    campaign_assets_by_campaign: Dict[str, List[Dict[str, Any]]] = {}
    if include_campaign_assets and campaign_ids_seen:
        ids_csv = ", ".join(campaign_ids_seen)
        q_ca = f"""
            SELECT
              campaign.id,
              campaign_asset.resource_name,
              campaign_asset.field_type,
              campaign_asset.status,
              campaign_asset.source,
              campaign_asset.primary_status,
              campaign_asset.primary_status_reasons,
              asset.id,
              asset.name,
              asset.type,
              asset.final_urls,
              asset.sitelink_asset.link_text,
              asset.sitelink_asset.description1,
              asset.sitelink_asset.description2,
              asset.callout_asset.callout_text,
              asset.structured_snippet_asset.header,
              asset.structured_snippet_asset.values,
              asset.call_asset.phone_number,
              asset.text_asset.text,
              asset.image_asset.full_size.url,
              asset.policy_summary.approval_status,
              asset.policy_summary.policy_topic_entries
            FROM campaign_asset
            WHERE campaign_asset.status != REMOVED
              AND campaign.id IN ({ids_csv})
        """.strip()
        try:
            for batch in ga_service.search_stream(customer_id=cid, query=q_ca):
                for r in batch.results:
                    this_cap_id = str(r.campaign.id)
                    ca = r.campaign_asset
                    a = r.asset
                    a_ps = _extract_policy_summary(getattr(a, "policy_summary", None))
                    primary_status = _proto_enum_name(getattr(ca, "primary_status", None))
                    primary_reasons = [
                        _proto_enum_name(x) for x in (getattr(ca, "primary_status_reasons", None) or [])
                    ]
                    sl = getattr(a, "sitelink_asset", None)
                    co = getattr(a, "callout_asset", None)
                    sn = getattr(a, "structured_snippet_asset", None)
                    call = getattr(a, "call_asset", None)
                    item = {
                        "resource_name": str(ca.resource_name or ""),
                        "field_type": _proto_enum_name(getattr(ca, "field_type", None)),
                        "status": _proto_enum_name(getattr(ca, "status", None)),
                        "source": _proto_enum_name(getattr(ca, "source", None)),
                        "primary_status": primary_status,
                        "primary_status_reasons": primary_reasons,
                        "asset_id": str(a.id),
                        "asset_name": str(a.name or ""),
                        "asset_type": _proto_enum_name(getattr(a, "type_", None)),
                        "final_urls": [str(u) for u in (getattr(a, "final_urls", None) or []) if str(u).strip()],
                        "sitelink": (
                            {
                                "link_text": str(getattr(sl, "link_text", "") or ""),
                                "description1": str(getattr(sl, "description1", "") or ""),
                                "description2": str(getattr(sl, "description2", "") or ""),
                            }
                            if sl and getattr(sl, "link_text", "")
                            else None
                        ),
                        "callout_text": str(getattr(co, "callout_text", "") or "") if co else "",
                        "structured_snippet": (
                            {
                                "header": str(getattr(sn, "header", "") or ""),
                                "values": [str(v) for v in (getattr(sn, "values", None) or [])],
                            }
                            if sn and getattr(sn, "header", "")
                            else None
                        ),
                        "phone_number": str(getattr(call, "phone_number", "") or "") if call else "",
                        "text": str(getattr(getattr(a, "text_asset", None), "text", "") or ""),
                        "image_url": str(
                            getattr(getattr(getattr(a, "image_asset", None), "full_size", None), "url", "") or ""
                        ),
                        "policy_summary": a_ps,
                    }
                    campaign_assets_by_campaign.setdefault(this_cap_id, []).append(item)
                    if _is_policy_flagged(a_ps, primary_status):
                        policy_issues.append(
                            {
                                "scope": "CAMPAIGN_ASSET",
                                "campaign_id": this_cap_id,
                                "field_type": item["field_type"],
                                "asset_id": item["asset_id"],
                                "resource_name": item["resource_name"],
                                "final_urls": item["final_urls"],
                                "sitelink": item["sitelink"],
                                "callout_text": item["callout_text"],
                                "structured_snippet": item["structured_snippet"],
                                "text": item["text"],
                                "primary_status": primary_status,
                                "primary_status_reasons": primary_reasons,
                                "policy_summary": a_ps,
                            }
                        )
        except GoogleAdsException as ex:
            raise GoogleAdsHelperError(
                f"Google Ads API error (campaign_asset) for customer {cid}:\n{_format_googleads_exception(ex)}"
            ) from ex
        except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
            raise GoogleAdsHelperError(f"Transport error (campaign_asset) for customer {cid}: {ex}") from ex

    asset_groups = list(ag_map.values())
    return {
        "asset_groups": asset_groups,
        "campaign_assets_by_campaign": campaign_assets_by_campaign,
        "policy_issues": policy_issues,
        "summary": {
            "asset_group_count": len(asset_groups),
            "policy_issue_count": len(policy_issues),
        },
    }


def update_pmax_asset_group(
    client: GoogleAdsClient,
    customer_id: str,
    asset_group_id: str,
    *,
    final_urls: Optional[List[str]] = None,
    path1: Optional[str] = None,
    path2: Optional[str] = None,
    status: Optional[str] = None,
    business_name: Optional[str] = None,
    headlines: Optional[List[str]] = None,
    long_headlines: Optional[List[str]] = None,
    descriptions: Optional[List[str]] = None,
    remove_asset_group_asset_resource_names: Optional[List[str]] = None,
    search_themes: Optional[List[str]] = None,
    remove_signal_resource_names: Optional[List[str]] = None,
    final_url_expansion: Optional[bool] = None,
    text_asset_automation: Optional[bool] = None,
) -> Dict[str, Any]:
    """
    Cập nhật PMax Asset Group (final_urls, path1/path2, status, thay thế nguyên tử
    HEADLINE/LONG_HEADLINE/DESCRIPTION/BUSINESS_NAME, cập nhật Search Themes, và
    bật/tắt asset_automation_settings như Final URL expansion / Text customization).
    """
    cid = normalize_google_ads_customer_id(customer_id)
    ag_id = str(asset_group_id or "").strip().replace("-", "")
    if not cid or not ag_id.isdigit():
        raise GoogleAdsHelperError("customer_id và asset_group_id hợp lệ là bắt buộc.")

    ga_service = client.get_service("GoogleAdsService")
    q_lookup = f"""
        SELECT
          campaign.id,
          campaign.resource_name,
          campaign.asset_automation_settings,
          asset_group.id,
          asset_group.resource_name
        FROM asset_group
        WHERE asset_group.id = {ag_id}
          AND asset_group.status != REMOVED
        LIMIT 1
    """.strip()
    camp_id = ""
    camp_rn = ""
    ag_rn = ""
    existing_auto: Dict[int, int] = {}
    try:
        for batch in ga_service.search_stream(customer_id=cid, query=q_lookup):
            for r in batch.results:
                camp_id = str(r.campaign.id)
                camp_rn = str(r.campaign.resource_name or "")
                ag_rn = str(r.asset_group.resource_name or "")
                for s in (getattr(r.campaign, "asset_automation_settings", None) or []):
                    t_val = int(getattr(s, "asset_automation_type", 0) or 0)
                    s_val = int(getattr(s, "asset_automation_status", 0) or 0)
                    if t_val:
                        existing_auto[t_val] = s_val
    except GoogleAdsException as ex:
        raise GoogleAdsHelperError(
            f"Google Ads API error looking up asset_group {ag_id}:\n{_format_googleads_exception(ex)}"
        ) from ex
    except (google_api_exceptions.GoogleAPICallError, google_api_exceptions.RetryError) as ex:
        raise GoogleAdsHelperError(f"Transport error looking up asset_group {ag_id}: {ex}") from ex

    if not ag_rn:
        raise GoogleAdsHelperError(f"Không tìm thấy asset_group_id={ag_id} trên customer {cid}.")

    updated_fields: List[str] = []

    # 1) Update AssetGroup metadata (final_urls, path1, path2, status)
    ag_op = client.get_type("AssetGroupOperation")
    ag_upd = ag_op.update
    ag_upd.resource_name = ag_rn
    ag_mask: List[str] = []
    if final_urls is not None:
        cleaned_urls = [str(u).strip() for u in final_urls if str(u).strip()]
        if not cleaned_urls:
            raise GoogleAdsHelperError("final_urls không được rỗng.")
        for u in cleaned_urls:
            ag_upd.final_urls.append(u)
        ag_mask.append("final_urls")
    if path1 is not None:
        p1 = str(path1).strip()
        if len(p1) > 15:
            raise GoogleAdsHelperError(f"path1 vượt 15 ký tự ({len(p1)}): {p1!r}")
        ag_upd.path1 = p1
        ag_mask.append("path1")
    if path2 is not None:
        p2 = str(path2).strip()
        if len(p2) > 15:
            raise GoogleAdsHelperError(f"path2 vượt 15 ký tự ({len(p2)}): {p2!r}")
        ag_upd.path2 = p2
        ag_mask.append("path2")
    if status is not None and str(status).strip():
        st_name = str(status).strip().upper()
        st_enum = client.enums.AssetGroupStatusEnum
        st_val = getattr(st_enum, st_name, None)
        if st_val is None or st_name not in ("ENABLED", "PAUSED"):
            raise GoogleAdsHelperError(f"status AssetGroup không hợp lệ: {status!r}. Dùng ENABLED hoặc PAUSED.")
        ag_upd.status = st_val
        ag_mask.append("status")

    if ag_mask:
        ag_op.update_mask.CopyFrom(FieldMask(paths=ag_mask))
        ag_service = client.get_service("AssetGroupService")
        try:
            ag_service.mutate_asset_groups(customer_id=cid, operations=[ag_op])
        except GoogleAdsException as ex:
            raise GoogleAdsHelperError(
                f"Google Ads API error updating AssetGroup {ag_id}:\n{_format_googleads_exception(ex)}"
            ) from ex
        updated_fields.extend(ag_mask)

    # 2) Atomic replacement of AssetGroupAssets (text / business_name) + explicit removals
    replace_specs: List[Tuple[str, List[str]]] = []
    if headlines is not None:
        h_clean = [str(x).strip() for x in headlines if str(x).strip()]
        if len(h_clean) < 3 or len(h_clean) > 15:
            raise GoogleAdsHelperError("PMax headlines phải có từ 3 đến 15 dòng.")
        for t in h_clean:
            if len(t) > 30:
                raise GoogleAdsHelperError(f"Short Headline vượt 30 ký tự ({len(t)}): {t!r}")
        replace_specs.append(("HEADLINE", h_clean))
    if long_headlines is not None:
        lh_clean = [str(x).strip() for x in long_headlines if str(x).strip()]
        if len(lh_clean) < 1 or len(lh_clean) > 5:
            raise GoogleAdsHelperError("PMax long_headlines phải có từ 1 đến 5 dòng.")
        for t in lh_clean:
            if len(t) > 90:
                raise GoogleAdsHelperError(f"Long Headline vượt 90 ký tự ({len(t)}): {t!r}")
        replace_specs.append(("LONG_HEADLINE", lh_clean))
    if descriptions is not None:
        d_clean = [str(x).strip() for x in descriptions if str(x).strip()]
        if len(d_clean) < 2 or len(d_clean) > 5:
            raise GoogleAdsHelperError("PMax descriptions phải có từ 2 đến 5 dòng.")
        for t in d_clean:
            if len(t) > 90:
                raise GoogleAdsHelperError(f"Description vượt 90 ký tự ({len(t)}): {t!r}")
        replace_specs.append(("DESCRIPTION", d_clean))
    if business_name is not None and str(business_name).strip():
        bn = str(business_name).strip()
        if len(bn) > 25:
            raise GoogleAdsHelperError(f"business_name vượt 25 ký tự ({len(bn)}): {bn!r}")
        replace_specs.append(("BUSINESS_NAME", [bn]))

    explicit_removals = [
        str(x).strip() for x in (remove_asset_group_asset_resource_names or []) if str(x).strip()
    ]
    created_asset_links: List[str] = []
    removed_asset_links: List[str] = []

    if replace_specs or explicit_removals:
        field_enum = client.enums.AssetFieldTypeEnum
        replace_field_names = {ft for ft, _ in replace_specs}
        to_remove_rns: List[str] = list(explicit_removals)
        if replace_field_names:
            q_existing_aga = f"""
                SELECT
                  asset_group_asset.resource_name,
                  asset_group_asset.field_type
                FROM asset_group_asset
                WHERE asset_group.id = {ag_id}
                  AND asset_group_asset.status != REMOVED
            """.strip()
            try:
                for batch in ga_service.search_stream(customer_id=cid, query=q_existing_aga):
                    for r in batch.results:
                        ft_name = _proto_enum_name(getattr(r.asset_group_asset, "field_type", None))
                        rn = str(r.asset_group_asset.resource_name or "")
                        if ft_name in replace_field_names and rn and rn not in to_remove_rns:
                            to_remove_rns.append(rn)
            except GoogleAdsException as ex:
                raise GoogleAdsHelperError(
                    f"Google Ads API error querying existing AssetGroupAssets:\n{_format_googleads_exception(ex)}"
                ) from ex

        new_asset_rns_by_ft: List[Tuple[str, List[str]]] = []
        if replace_specs:
            asset_service = client.get_service("AssetService")
            asset_ops: List[Any] = []
            flat_ft: List[str] = []
            for ft_name, texts in replace_specs:
                for txt in texts:
                    aop = client.get_type("AssetOperation")
                    aop.create.text_asset.text = txt
                    asset_ops.append(aop)
                    flat_ft.append(ft_name)
            try:
                a_resp = asset_service.mutate_assets(customer_id=cid, operations=asset_ops)
            except GoogleAdsException as ex:
                raise GoogleAdsHelperError(
                    f"Google Ads API error creating text assets:\n{_format_googleads_exception(ex)}"
                ) from ex
            grouped: Dict[str, List[str]] = {}
            for ft_name, res in zip(flat_ft, a_resp.results):
                grouped.setdefault(ft_name, []).append(str(res.resource_name))
            for ft_name, _ in replace_specs:
                new_asset_rns_by_ft.append((ft_name, grouped.get(ft_name, [])))

        aga_ops: List[Any] = []
        for rn in to_remove_rns:
            op = client.get_type("AssetGroupAssetOperation")
            op.remove = rn
            aga_ops.append(op)
        for ft_name, asset_rns in new_asset_rns_by_ft:
            ft_val = getattr(field_enum, ft_name)
            for asset_rn in asset_rns:
                op = client.get_type("AssetGroupAssetOperation")
                op.create.asset_group = ag_rn
                op.create.asset = asset_rn
                op.create.field_type = ft_val
                aga_ops.append(op)

        if aga_ops:
            aga_service = client.get_service("AssetGroupAssetService")
            try:
                aga_resp = aga_service.mutate_asset_group_assets(customer_id=cid, operations=aga_ops)
            except GoogleAdsException as ex:
                raise GoogleAdsHelperError(
                    f"Google Ads API error mutating AssetGroupAssets:\n{_format_googleads_exception(ex)}"
                ) from ex
            n_rem = len(to_remove_rns)
            for idx, res in enumerate(aga_resp.results):
                if idx < n_rem:
                    removed_asset_links.append(str(res.resource_name))
                else:
                    created_asset_links.append(str(res.resource_name))
            for ft_name, _ in replace_specs:
                updated_fields.append(ft_name.lower())
            if explicit_removals:
                updated_fields.append("removed_asset_links")

    # 3) Search Themes / Signal removals
    sig_removals = [str(x).strip() for x in (remove_signal_resource_names or []) if str(x).strip()]
    search_theme_count: Optional[int] = None
    if search_themes is not None or sig_removals:
        sig_ops: List[Any] = []
        to_rem_sig: List[str] = list(sig_removals)
        to_create_themes: List[str] = []
        deduped_themes: List[str] = []
        if search_themes is not None:
            desired_by_norm: Dict[str, str] = {}
            for raw_t in search_themes:
                t = str(raw_t).strip()
                if not t:
                    continue
                norm = t.lower()
                if norm not in desired_by_norm:
                    desired_by_norm[norm] = t
                    deduped_themes.append(t)

            existing_by_norm: Dict[str, str] = {}
            q_sig = f"""
                SELECT
                  asset_group_signal.resource_name,
                  asset_group_signal.search_theme.text
                FROM asset_group_signal
                WHERE asset_group.id = {ag_id}
            """.strip()
            try:
                for batch in ga_service.search_stream(customer_id=cid, query=q_sig):
                    for r in batch.results:
                        st_txt = str(getattr(getattr(r.asset_group_signal, "search_theme", None), "text", "") or "").strip()
                        rn = str(r.asset_group_signal.resource_name or "")
                        if st_txt and rn:
                            norm = st_txt.lower()
                            existing_by_norm[norm] = rn
                            if norm not in desired_by_norm and rn not in to_rem_sig:
                                to_rem_sig.append(rn)
            except GoogleAdsException as ex:
                raise GoogleAdsHelperError(
                    f"Google Ads API error querying AssetGroupSignals:\n{_format_googleads_exception(ex)}"
                ) from ex

            for norm, t in desired_by_norm.items():
                if norm not in existing_by_norm:
                    to_create_themes.append(t)

        for rn in to_rem_sig:
            sop = client.get_type("AssetGroupSignalOperation")
            sop.remove = rn
            sig_ops.append(sop)
        for theme in to_create_themes:
            sop = client.get_type("AssetGroupSignalOperation")
            sop.create.asset_group = ag_rn
            sop.create.search_theme.text = theme
            sig_ops.append(sop)

        if sig_ops:
            sig_service = client.get_service("AssetGroupSignalService")
            try:
                sig_service.mutate_asset_group_signals(customer_id=cid, operations=sig_ops)
            except GoogleAdsException as ex:
                raise GoogleAdsHelperError(
                    f"Google Ads API error mutating AssetGroupSignals:\n{_format_googleads_exception(ex)}"
                ) from ex
        if search_themes is not None:
            search_theme_count = len(deduped_themes)
            updated_fields.append("search_themes")
        if sig_removals:
            updated_fields.append("removed_signals")

    # 4) Campaign-level PMax asset automation settings (Final URL expansion / Text customization)
    automation_out: List[Dict[str, str]] = []
    if final_url_expansion is not None or text_asset_automation is not None:
        aat_enum = client.enums.AssetAutomationTypeEnum
        aas_enum = client.enums.AssetAutomationStatusEnum
        if final_url_expansion is not None:
            existing_auto[int(aat_enum.FINAL_URL_EXPANSION_TEXT_ASSET_AUTOMATION)] = (
                int(aas_enum.OPTED_IN) if final_url_expansion else int(aas_enum.OPTED_OUT)
            )
        if text_asset_automation is not None:
            existing_auto[int(aat_enum.TEXT_ASSET_AUTOMATION)] = (
                int(aas_enum.OPTED_IN) if text_asset_automation else int(aas_enum.OPTED_OUT)
            )

        camp_service = client.get_service("CampaignService")
        cop = client.get_type("CampaignOperation")
        cop.update.resource_name = camp_rn
        for t_int, s_int in sorted(existing_auto.items()):
            setting = type(cop.update).AssetAutomationSetting()
            setting.asset_automation_type = t_int
            setting.asset_automation_status = s_int
            cop.update.asset_automation_settings.append(setting)
            automation_out.append(
                {
                    "type": _proto_enum_name(aat_enum(t_int)),
                    "status": _proto_enum_name(aas_enum(s_int)),
                }
            )
        cop.update_mask.CopyFrom(FieldMask(paths=["asset_automation_settings"]))
        try:
            camp_service.mutate_campaigns(customer_id=cid, operations=[cop])
        except GoogleAdsException as ex:
            raise GoogleAdsHelperError(
                f"Google Ads API error updating campaign asset_automation_settings:\n{_format_googleads_exception(ex)}"
            ) from ex
        updated_fields.append("asset_automation_settings")

    if not updated_fields:
        raise GoogleAdsHelperError("Không có trường nào được truyền để cập nhật Asset Group PMax.")

    return {
        "customer_id": cid,
        "campaign_id": camp_id,
        "asset_group_id": ag_id,
        "asset_group_resource_name": ag_rn,
        "updated_fields": updated_fields,
        "removed_asset_links_count": len(removed_asset_links),
        "created_asset_links_count": len(created_asset_links),
        "search_theme_count": search_theme_count,
        "asset_automation_settings": automation_out,
    }


