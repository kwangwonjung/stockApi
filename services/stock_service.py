from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, time as dt_time, timedelta, timezone
import os
import threading
import time
from core.config import ETF_URL, INDEX_URL, STOCK_URL, URL
from core.database import supabase
from dateutil.relativedelta import relativedelta
from dotenv import load_dotenv
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

load_dotenv()

service_key = os.getenv("SERVICE_KEY", "")
KST = timezone(timedelta(hours=9))


def process_stock_month_data(
    dtStockStartBaseDt_text, dtStockEndBaseDt_value, bstockSum=True
):
  """주식 일별 데이터를 수집하고 Supabase에 업서트하는 메인 함수"""
  try:
    params = {"p_stock_name": ""}
    response = supabase.rpc("stock_mt_std_select", params).execute()
    rows = response.data

    if not rows:
      return {
          "status": "success",
          "message": "조회된 주식 데이터가 없습니다.",
          "count": 0,
      }

    strStartDate = dtStockStartBaseDt_text.replace("/", "") + "01"
    end_date_plus_1 = dtStockEndBaseDt_value + relativedelta(months=1)
    strEndDate = end_date_plus_1.strftime("%Y%m") + "01"
    strEndDate2 = dtStockEndBaseDt_value.strftime("%Y%m")

    result = set_day_data(
        rows, strStartDate, strEndDate, strEndDate2, bstockSum
    )
    return result

  except Exception as e:
    return {"status": "error", "message": str(e)}


def process_stock_50day_data():
  """
    C의 setStockToDayCreate 로직을 반영한 파라미터 없는 일별 데이터 수집 함수
    명칭: process_stock_50day_data
    """
  try:
    params = {"p_stock_name": ""}
    response = supabase.rpc("stock_mt_day_select", params).execute()
    rows = response.data

    if not rows:
      return {
          "status": "success",
          "message": "조회된 주식 데이터가 없습니다.",
          "processed_count": 0,
      }

    strStartDate = str(rows[0].get("yyyymmdd", ""))
    strEndDate = "TODAY"
    gubn = "TODAY"

    result = set_stock_sum_data(
        gubn=gubn,
        beginBasDt=strStartDate,
        strEndDate=strEndDate,
    )
    return result

  except Exception as e:
    return {"status": "error", "message": str(e)}


def process_stock_day_data():
  try:
    params = {"p_stock_name": ""}
    response = supabase.rpc("stock_mt_day_select", params).execute()
    rows = response.data

    if not rows:
      return {
          "status": "success",
          "message": "조회된 주식 데이터가 없습니다.",
          "processed_count": 0,
      }

    today = datetime.now(KST)

    beginBasDt = (today - timedelta(days=50)).strftime("%Y%m%d")
    endBasDt = (today).strftime("%Y%m%d")

    result = set_day_data(rows=rows, beginBasDt=beginBasDt, endBasDt=endBasDt)
    return result

  except Exception as e:
    return {"status": "error", "message": str(e)}


def _fetch_single_stock_items(session, headers, dr, beginBasDt, endBasDt):
  """단일 종목의 API 데이터를 호출하여 업서트할 데이터 리스트를 반환하는 내부 워커 함수"""
  strStockCode = str(dr.get("stock_code", ""))
  stockGubn = str(dr.get("stock_gubn", ""))
  upsert_items = []

  try:
    if strStockCode == "KOSPI":
      likeSrtnCd = "&idxNm=코스피&numOfRows=10000"
      targetURL = (
          URL
          + INDEX_URL
          + "&serviceKey="
          + service_key
          + f"&beginBasDt={beginBasDt}&endBasDt={endBasDt}"
          + likeSrtnCd
      )
    elif stockGubn == "ETF":
      likeSrtnCd = f"&likeSrtnCd={strStockCode}&numOfRows=10000"
      targetURL = (
          URL
          + ETF_URL
          + "&serviceKey="
          + service_key
          + f"&beginBasDt={beginBasDt}&endBasDt={endBasDt}"
          + likeSrtnCd
      )
    else:
      likeSrtnCd = f"&likeSrtnCd={strStockCode}&numOfRows=10000"
      targetURL = (
          URL
          + STOCK_URL
          + "&serviceKey="
          + service_key
          + f"&beginBasDt={beginBasDt}&endBasDt={endBasDt}"
          + likeSrtnCd
      )

    time.sleep(0.15)
    res = session.get(targetURL, headers=headers, timeout=(15, 45))

    if res.status_code != 200:
      print(
          f"⚠️ [API 응답 에러] 종목코드: {strStockCode} | 상태코드:"
          f" {res.status_code}"
      )
      return strStockCode, False, upsert_items

    r = res.json()
    item_list = (
        r.get("response", {}).get("body", {}).get("items", {}).get("item")
    )

    if not item_list:
      return strStockCode, False, upsert_items

    if isinstance(item_list, dict):
      item_list = [item_list]

    for o in item_list:
      upsert_items.append({
          "p_stock_code": strStockCode,
          "p_yyyymmdd": str(o.get("basDt", "")),
          "p_close_price": str(o.get("clpr", "")),
      })

    return strStockCode, True, upsert_items

  except Exception as e:
    print(
        f"❌ [에러 발생 종목 - 일별 데이터] 종목코드: {strStockCode} | 에러 내용:"
        f" {str(e)}"
    )
    return strStockCode, False, upsert_items


def set_day_data(rows, beginBasDt, endBasDt):
  """공공데이터 TPS 제한(429) 및 윈도우 소켓 충돌(10035)을 방지하면서 속도를 개선한 함수"""

  headers = {
      "user-agent": (
          "Mozilla/4.0 (compatible; MSIE 6.0; Windows NT 5.2; .NET CLR"
          " 1.0.3705;)"
      )
  }

  session = requests.Session()
  retries = Retry(
      total=5,
      backoff_factor=1.0,
      status_forcelist=[429, 500, 502, 503, 504],
  )
  adapter = HTTPAdapter(max_retries=retries, pool_connections=5, pool_maxsize=5)
  session.mount("https://", adapter)

  success_count = 0
  all_upsert_list = []

  with ThreadPoolExecutor(max_workers=3) as api_executor:
    futures = [
        api_executor.submit(
            _fetch_single_stock_items, session, headers, dr, beginBasDt, endBasDt
        )
        for dr in rows
    ]

    for future in as_completed(futures):
      _, is_success, items = future.result()
      if is_success:
        success_count += 1
        all_upsert_list.extend(items)

  for iht in all_upsert_list:
    try:
      supabase.rpc("stock_upsert", iht).execute()
    except Exception as e:
      print(f"❌ [DB 업서트 에러]: {str(e)}")

  return {
      "status": "success",
      "message": "일별 데이터가 생성되었습니다.",
      "processed_count": success_count,
  }


def set_stock_sum_data(gubn, beginBasDt, strEndDate):
  """요약 데이터 처리 및 업서트 함수"""
  try:
    ht2 = {
        "p_gubn": gubn,
        "p_from_yyyymmdd": beginBasDt,
        "p_to_yyyymmdd": strEndDate,
    }
    supabase.rpc("stock_sum_upsert_all", ht2).execute()

    return {
        "status": "success",
        "message": "요약 데이터가 생성되었습니다.",
    }

  except Exception as e:
    print(f"❌ [에러 발생 - 요약 데이터] 에러 내용: {str(e)}")
    return {"status": "error", "message": str(e)}


###################
# 종목 마스터 조회
###################
def get_stock_mt_std_list(stock_name: str = ""):
  """stock_mt_std_select RPC를 호출해 기준 종목 목록을 조회하는 서비스 함수"""
  try:
    params = {"p_stock_name": stock_name}
    response = supabase.rpc("stock_mt_std_select", params).execute()
    rows = response.data or []

    return {
        "status": "success",
        "data": rows,
        "count": len(rows),
    }

  except Exception as e:
    return {"status": "error", "message": str(e)}


###################
# 종목 집계 기간 조회
###################
def get_stock_periods(user_code: str = "musicholic"):
  """stock_periods RPC를 호출해 조회 기간 목록을 반환하는 서비스 함수"""
  try:
    params = {"p_user_code": user_code}
    response = supabase.rpc("stock_periods", params).execute()
    rows = response.data or []

    return {
        "status": "success",
        "data": rows,
        "count": len(rows),
    }

  except Exception as e:
    return {"status": "error", "message": str(e)}


###################
# 종목 집계 조회
###################

NAVER_INDEX_URL = (
    "https://polling.finance.naver.com/api/realtime/domestic/index/{index_code}"
)
NAVER_POLLING_URL = (
    "https://polling.finance.naver.com/api/realtime/domestic/v2/stock"
    "?itemCodes={stock_code}"
)
NAVER_NXT_POLLING_URL = (
    "https://polling.finance.naver.com/api/realtime/domestic/NXT/stock"
    "/{stock_code}"
)
NAVER_MOBILE_BASIC_URL = "https://m.stock.naver.com/api/stock/{stock_code}/basic"
NAVER_CONSENSUS_URL = (
    "https://stock.naver.com/api/stockSecurity/items/v2/domestic/"
    "{stock_code}/consensus"
)
NAVER_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Referer": "https://stock.naver.com/",
    "Accept": "application/json, text/plain, */*",
}

NAVER_CACHE_TTL_SEC = float(os.getenv("NAVER_CACHE_TTL_SEC", "30"))
_NAVER_CACHE: dict[str, tuple[float, float | int | str | None]] = {}
_NAVER_CACHE_LOCK = threading.Lock()
_NAVER_TARGET_PRICE_CACHE: dict[str, tuple[float, float | int | None]] = {}
_NAVER_TARGET_PRICE_CACHE_LOCK = threading.Lock()
_NAVER_SESSION: requests.Session | None = None
_NAVER_SESSION_LOCK = threading.Lock()


def _is_nxt_polling_window(now_kst: datetime | None = None) -> bool:
  """KST 08:00~09:00, 15:40~20:00 구간 여부 확인"""
  current = (now_kst or datetime.now(KST)).time()
  in_morning = dt_time(8, 0) <= current < dt_time(9, 0)
  in_after = dt_time(15, 40) <= current <= dt_time(20, 0)
  return in_morning or in_after


def get_naver_polling_url(now_kst: datetime | None = None) -> tuple[str, bool]:
  """현재 시각 기준 폴링 URL과 NXT 여부 반환"""
  if _is_nxt_polling_window(now_kst):
    return NAVER_NXT_POLLING_URL, True
  return NAVER_POLLING_URL, False


def _get_naver_session(pool_size: int = 16) -> requests.Session:
  global _NAVER_SESSION
  if _NAVER_SESSION is not None:
    return _NAVER_SESSION

  with _NAVER_SESSION_LOCK:
    if _NAVER_SESSION is None:
      session = requests.Session()
      retries = Retry(
          total=2,
          backoff_factor=0.2,
          status_forcelist=[429, 502, 503, 504],
      )
      adapter = HTTPAdapter(
          max_retries=retries,
          pool_connections=pool_size,
          pool_maxsize=pool_size,
      )
      session.mount("https://", adapter)
      session.headers.update(NAVER_HEADERS)
      _NAVER_SESSION = session
  return _NAVER_SESSION


def _parse_price_value(val: object) -> float | int | str | None:
  if val is None or val == "":
    return None
  if isinstance(val, (int, float)):
    return val
  if isinstance(val, str):
    cleaned = val.replace(",", "").strip()
    if not cleaned:
      return None
    try:
      return int(cleaned) if cleaned.isdigit() else float(cleaned)
    except ValueError:
      return cleaned
  return None


def _extract_nxt_close_price_raw(payload: object) -> float | int | str | None:
  """NXT 응답에서 closePriceRaw 프로퍼티만 추출"""
  if isinstance(payload, list):
    for item in payload:
      val = _extract_nxt_close_price_raw(item)
      if val is not None:
        return val
    return None

  if not isinstance(payload, dict):
    return None

  if "closePriceRaw" in payload:
    parsed = _parse_price_value(payload.get("closePriceRaw"))
    if parsed is not None:
      return parsed

  for nested in payload.values():
    if isinstance(nested, (dict, list)):
      val = _extract_nxt_close_price_raw(nested)
      if val is not None:
        return val
  return None


def _extract_last_price(payload: object) -> float | int | str | None:
  """네이버 응답에서 closePriceRaw / currentPrice(종가)를 우선 추출"""
  if isinstance(payload, list):
    for item in payload:
      val = _extract_last_price(item)
      if val is not None:
        return val
    return None

  if not isinstance(payload, dict):
    return None

  for key in (
      "closePriceRaw",
      "currentPrice",
      "current_price",
      "closePrice",
      "close_price",
      "last_price",
      "lastPrice",
  ):
    parsed = _parse_price_value(payload.get(key))
    if parsed is not None:
      return parsed

  for container_key in (
      "datas",
      "items",
      "list",
      "data",
      "result",
      "consensus",
      "stockInfo",
  ):
    nested = payload.get(container_key)
    if isinstance(nested, (dict, list)):
      val = _extract_last_price(nested)
      if val is not None:
        return val
  return None


def _extract_target_price_mean(payload: object) -> float | int | None:
  """네이버 컨센서스 응답에서 targetPriceMean 값을 재귀적으로 추출"""
  if isinstance(payload, list):
    for item in payload:
      val = _extract_target_price_mean(item)
      if val is not None:
        return val
    return None

  if not isinstance(payload, dict):
    return None

  for key in ("targetPriceMean", "target_price_mean"):
    parsed = _parse_price_value(payload.get(key))
    if isinstance(parsed, (int, float)):
      return parsed

  for nested in payload.values():
    if isinstance(nested, (dict, list)):
      val = _extract_target_price_mean(nested)
      if val is not None:
        return val
  return None


def fetch_naver_last_price(stock_code: str, timeout: float = 3.0):
  code = (stock_code or "").strip()
  if not code:
    return None

  upper_code = code.upper()
  polling_template, is_nxt = get_naver_polling_url()
  cache_key = (
      upper_code
      if upper_code == "KOSPI"
      else f"{'nxt' if is_nxt else 'v2'}:{upper_code}"
  )

  now = time.monotonic()
  if NAVER_CACHE_TTL_SEC > 0:
    with _NAVER_CACHE_LOCK:
      cached = _NAVER_CACHE.get(cache_key)
      if cached and (now - cached[0]) < NAVER_CACHE_TTL_SEC:
        return cached[1]

  if upper_code == "KOSPI":
    candidates = [(NAVER_INDEX_URL.format(index_code=upper_code), False)]
  elif is_nxt:
    candidates = [
        (polling_template.format(stock_code=code), True),          # 1) NXT (closePriceRaw)
        (NAVER_POLLING_URL.format(stock_code=code), False),       # 2) v2/stock 폴백
        (NAVER_MOBILE_BASIC_URL.format(stock_code=code), False),  # 3) m.stock 폴백
    ]
  else:
    candidates = [
        (polling_template.format(stock_code=code), False),
        (NAVER_MOBILE_BASIC_URL.format(stock_code=code), False),
    ]

  session = _get_naver_session()
  for url, use_nxt_extractor in candidates:
    try:
      res = session.get(url, timeout=timeout)
      res.raise_for_status()
      payload = res.json()
      price = (
          _extract_nxt_close_price_raw(payload)
          if use_nxt_extractor
          else _extract_last_price(payload)
      )
      if price is not None:
        if NAVER_CACHE_TTL_SEC > 0:
          with _NAVER_CACHE_LOCK:
            _NAVER_CACHE[cache_key] = (time.monotonic(), price)
        return price
    except Exception as e:
      print(f"[NAVER ERR] url={url} code={code} err={e!r}")

  return None


def fetch_naver_target_price(
    stock_code: str, timeout: float = 3.0
) -> float | int | None:
  """네이버 컨센서스 API에서 targetPriceMean 조회 (KOSPI 제외)"""
  code = (stock_code or "").strip()
  if not code:
    return None

  upper_code = code.upper()
  if upper_code == "KOSPI":
    return None

  now = time.monotonic()
  if NAVER_CACHE_TTL_SEC > 0:
    with _NAVER_TARGET_PRICE_CACHE_LOCK:
      cached = _NAVER_TARGET_PRICE_CACHE.get(upper_code)
      if cached and (now - cached[0]) < NAVER_CACHE_TTL_SEC:
        return cached[1]

  url = NAVER_CONSENSUS_URL.format(stock_code=code)
  session = _get_naver_session()
  try:
    res = session.get(url, timeout=timeout)
    res.raise_for_status()
    target_price = _extract_target_price_mean(res.json())
    if NAVER_CACHE_TTL_SEC > 0:
      with _NAVER_TARGET_PRICE_CACHE_LOCK:
        _NAVER_TARGET_PRICE_CACHE[upper_code] = (time.monotonic(), target_price)
    return target_price
  except Exception as e:
    print(f"[NAVER CONSENSUS ERR] url={url} code={code} err={e!r}")
    return None


def _to_float(val: object) -> float | None:
  if val is None or val == "":
    return None
  if isinstance(val, bool):
    return None
  if isinstance(val, (int, float)):
    return float(val)
  if isinstance(val, str):
    cleaned = val.replace(",", "").strip()
    if not cleaned:
      return None
    try:
      return float(cleaned)
    except ValueError:
      return None
  return None


def _calculate_stock_metrics(row: dict, last_price_raw: object) -> dict:
  """종가(last_price) 및 배당 금액 기준 파생 지표를 계산"""
  last_price = _to_float(last_price_raw)
  today_stock_avg = _to_float(row.get("today_stock_avg"))
  stock_avg = _to_float(row.get("stock_avg"))
  dvd_amt_01 = _to_float(row.get("dvd_amt_01"))
  dvd_amt_02 = _to_float(row.get("dvd_amt_02"))
  dvd_amt_03 = _to_float(row.get("dvd_amt_03"))

  diff_50 = (
      round(last_price - today_stock_avg, 2)
      if last_price is not None and today_stock_avg is not None
      else None
  )

  diff_avg = (
      round(last_price - stock_avg, 2)
      if last_price is not None and stock_avg is not None
      else None
  )

  rate = (
      round(((last_price / stock_avg) - 1.0) * 100.0, 2)
      if last_price is not None and stock_avg not in (None, 0.0)
      else None
  )

  if last_price not in (None, 0.0):
    dvd_rate_01 = round((dvd_amt_01 or 0.0) / last_price * 100.0, 2)
    dvd_rate_02 = round((dvd_amt_02 or 0.0) / last_price * 100.0, 2)
    dvd_rate_03 = round((dvd_amt_03 or 0.0) / last_price * 100.0, 2)
    dvd_rate_avg = round((dvd_rate_01 + dvd_rate_02 + dvd_rate_03) / 3.0, 2)
  else:
    dvd_rate_01 = 0.0 if dvd_amt_01 is not None else None
    dvd_rate_02 = 0.0 if dvd_amt_02 is not None else None
    dvd_rate_03 = 0.0 if dvd_amt_03 is not None else None
    dvd_rate_avg = (
        round((dvd_rate_01 + dvd_rate_02 + dvd_rate_03) / 3.0, 2)
        if all(v is not None for v in (dvd_rate_01, dvd_rate_02, dvd_rate_03))
        else None
    )

  return {
      "last_price": last_price_raw,
      "diff_50": diff_50,
      "diff_avg": diff_avg,
      "rate": rate,
      "dvd_rate_01": dvd_rate_01,
      "dvd_rate_02": dvd_rate_02,
      "dvd_rate_03": dvd_rate_03,
      "dvd_rate_avg": dvd_rate_avg,
  }


def get_stock_sum(
    from_yyyymm: str,
    to_yyyymm: str,
    stock_code: str = "",
    kospi_100: str = "",
    kospi_200: str = "",
    krx_100: str = "",
    korea_value: str = "",
    kospi_highdiv50: str = "",
    kospi_growth50: str = "",
    krx_reits: str = "",
    stock_yn: str = "",
    target_price: str = "",
    max_workers: int = 12,
):
  """stock_sum_select RPC를 호출해 종목 집계 데이터, 네이버 종가 및 파생 지표를 rate 오름차순으로 반환"""
  try:
    params = {
        "p_from_yyyymm": from_yyyymm,
        "p_to_yyyymm": to_yyyymm,
        "p_stock_code": stock_code,
        "p_kospi_100": kospi_100,
        "p_kospi_200": kospi_200,
        "p_krx_100": krx_100,
        "p_korea_value": korea_value,
        "p_kospi_highdiv50": kospi_highdiv50,
        "p_kospi_growth50": kospi_growth50,
        "p_krx_reits": krx_reits,
        "p_stock_yn": stock_yn,
    }
    response = supabase.rpc("stock_sum_select", params).execute()
    rows = list(response.data or [])

    unique_codes = {
        str(row.get("stock_code", "")).strip()
        for row in rows
        if isinstance(row, dict) and str(row.get("stock_code", "")).strip()
    }

    price_map: dict[str, float | int | str | None] = {}
    if unique_codes:
      workers = min(max_workers, len(unique_codes))
      with ThreadPoolExecutor(max_workers=workers) as executor:
        future_to_code = {
            executor.submit(fetch_naver_last_price, code): code
            for code in unique_codes
        }
        for future in as_completed(future_to_code):
          code = future_to_code[future]
          try:
            price_map[code] = future.result()
          except Exception:
            price_map[code] = None

    fetch_target_price = str(target_price or "").strip().upper() in (
        "Y",
        "TRUE",
        "1",
    )
    target_price_map: dict[str, float | int | None] = {}
    if fetch_target_price:
      target_codes = {
          code for code in unique_codes if code.upper() != "KOSPI"
      }
      if target_codes:
        workers = min(max_workers, len(target_codes))
        with ThreadPoolExecutor(max_workers=workers) as executor:
          future_to_code = {
              executor.submit(fetch_naver_target_price, code): code
              for code in target_codes
          }
          for future in as_completed(future_to_code):
            code = future_to_code[future]
            try:
              target_price_map[code] = future.result()
            except Exception:
              target_price_map[code] = None

    enriched_rows = []
    for row in rows:
      if isinstance(row, dict):
        code = str(row.get("stock_code", "")).strip()
        last_price_raw = price_map.get(code)
        metrics = _calculate_stock_metrics(row, last_price_raw)
        row_target_price = (
            target_price_map.get(code)
            if fetch_target_price and code.upper() != "KOSPI"
            else None
        )
        target_price_num = _to_float(row_target_price)
        target_price_85 = (
            round(target_price_num * 0.85, 2)
            if target_price_num is not None
            else None
        )
        target_price_89 = (
            round(target_price_num * 0.89, 2)
            if target_price_num is not None
            else None
        )
        enriched_rows.append({
            **row,
            **metrics,
            "target_price": row_target_price,
            "target_price_85": target_price_85,
            "target_price_89": target_price_89,
        })
      else:
        enriched_rows.append(row)

    enriched_rows.sort(
        key=lambda r: (
            float("inf")
            if not isinstance(r, dict) or r.get("rate") is None
            else float(r["rate"])
        )
    )

    return {
        "status": "success",
        "data": enriched_rows,
        "count": len(enriched_rows),
    }

  except Exception as e:
    return {"status": "error", "message": str(e)}