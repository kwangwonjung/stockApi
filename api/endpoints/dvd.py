from fastapi import APIRouter, HTTPException
from pydantic import BaseModel
from services.stock_dvdservice import get_dvd_mt_list
from services.stock_dvdservice import update_dvd_mt_year

router = APIRouter()

class DvdMtRequest(BaseModel):
  stock_code: str = ""  # 선택 입력 (전체 조회 시 빈 문자열 또는 생략)


@router.post("/dvdmt")
def create_or_query_dvd_mt(req: DvdMtRequest):
  """종목코드(stock_code)로 배당 마스터 데이터를 조회하는 REST API"""
  result = get_dvd_mt_list(stock_code=req.stock_code)
  if result.get("status") == "error":
    raise HTTPException(status_code=500, detail=result.get("message"))
  return result

class DvdMtYearUpdateRequest(BaseModel):
  stock_code: str
  dvd_std_day: str
  dvd_std_year: str

@router.post("/dvdmt/year")
def post_dvd_mt_year(req: DvdMtYearUpdateRequest):
  return update_dvd_mt_year(
      stock_code=req.stock_code,
      dvd_std_day=req.dvd_std_day,
      dvd_std_year=req.dvd_std_year,
  )