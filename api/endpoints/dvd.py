from fastapi import APIRouter, HTTPException
from pydantic import BaseModel
from services.stock_dvdservice import get_dvd_mt_list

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